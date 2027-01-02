package openhands

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Server owns the single local process and its terminal subprocesses.
// State, tool caches and server logs live outside the disposable project.
type Server struct {
	Client     *Client
	mu         sync.Mutex
	pid        int
	port       int
	generation uint64
}

func NewServer(c *Client) *Server { return &Server{Client: c, port: 8000} }

func (s *Server) command() *exec.Cmd {
	bin := os.Getenv("MYLCA_AGENT_SERVER")
	if bin == "" {
		bin = "agent-server"
	}
	cmd := exec.Command(bin, "--host", "127.0.0.1", "--port", strconv.Itoa(s.port))
	root := s.Client.root
	cmd.Dir = filepath.Join(root, ".context")
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	for _, name := range []string{"PATH", "LANG", "LC_ALL", "SSL_CERT_FILE", "NIX_SSL_CERT_FILE", "NIX_REMOTE", "TMPDIR", "USER", "SHELL"} {
		if value, ok := os.LookupEnv(name); ok {
			cmd.Env = append(cmd.Env, name+"="+value)
		}
	}
	cmd.Env = append(cmd.Env, "HOME="+cmd.Dir, "OH_CONVERSATIONS_PATH="+filepath.Join(cmd.Dir, "conversations"),
		"OH_WORKSPACE_PATH="+filepath.Join(root, "project"), "OH_TELEMETRY_CONSENT=false", "LITELLM_LOCAL_MODEL_COST_MAP=True",
		"XDG_CACHE_HOME="+filepath.Join(root, ".cache"))
	return cmd
}
func (s *Server) pidPath() string { return filepath.Join(s.Client.root, ".context", "agent.pid") }

func (s *Server) restore() error {
	if s.pid != 0 {
		return nil
	}
	raw, err := os.ReadFile(s.pidPath())
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read Agent Server PID: %w", err)
	}
	pid, err := strconv.Atoi(string(raw))
	if err != nil || pid <= 1 {
		return errors.New("invalid Agent Server PID")
	}
	pgid, err := syscall.Getpgid(pid)
	if err == syscall.ESRCH {
		return nil
	}
	if err != nil {
		return fmt.Errorf("identify Agent Server process group: %w", err)
	}
	// The PID file survives cold boots and checkpoints, but the process
	// does not. Treat a reused PID like an exited process; never signal it.
	if pgid != pid {
		return nil
	}
	out, err := exec.Command("ps", "-p", strconv.Itoa(pid), "-o", "command=").Output()
	if err != nil {
		if syscall.Kill(pid, 0) == syscall.ESRCH {
			return nil
		}
		return fmt.Errorf("identify Agent Server command: %w", err)
	}
	if !strings.Contains(string(out), "agent-server --host 127.0.0.1 --port "+strconv.Itoa(s.port)) {
		return nil
	}
	s.pid = pid
	return nil
}

func (s *Server) Ensure(ctx context.Context) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.restore(); err != nil {
		return 0, err
	}
	if s.pid == 0 || syscall.Kill(s.pid, 0) == syscall.ESRCH {
		if s.Client.Ready(ctx) {
			return 0, errors.New("unmanaged Agent Server")
		}
		cmd := s.command()
		if err := os.MkdirAll(cmd.Dir, 0700); err != nil {
			return 0, err
		}
		log, err := os.OpenFile(filepath.Join(cmd.Dir, "agent.log"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return 0, err
		}
		defer log.Close()
		cmd.Stdout, cmd.Stderr = log, log
		if err = cmd.Start(); err != nil {
			return 0, err
		}
		go cmd.Wait()
		s.pid = cmd.Process.Pid
		s.generation++
		if err = os.WriteFile(s.pidPath(), []byte(strconv.Itoa(s.pid)), 0600); err != nil {
			cmd.Process.Kill()
			return 0, err
		}
	}
	ctx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	for {
		if syscall.Kill(s.pid, 0) != nil {
			return 0, errors.New("Agent Server exited during startup")
		}
		if s.Client.Ready(ctx) {
			return s.generation, nil
		}
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-time.After(150 * time.Millisecond):
		}
	}
}

func (s *Server) Restart(ctx context.Context, id string) error {
	if _, err := s.Ensure(ctx); err != nil {
		return err
	}
	if id != "" {
		_, err := s.Client.get(ctx, id)
		return err
	}
	return nil
}

// The subprocess terminal starts a separate session. Include descendants
// even when their process group differs from the server's.
func children(ctx context.Context, pid int) ([]int, error) {
	out, err := exec.CommandContext(ctx, "ps", "-A", "-o", "pid=,ppid=,stat=").Output()
	if err != nil {
		return nil, err
	}
	byParent := map[int][]int{}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		var child, parent int
		var state string
		if _, err = fmt.Sscan(line, &child, &parent, &state); err != nil {
			return nil, err
		}
		if !strings.HasPrefix(state, "Z") {
			byParent[parent] = append(byParent[parent], child)
		}
	}
	ids := []int{pid}
	for i := 0; i < len(ids); i++ {
		ids = append(ids, byParent[ids[i]]...)
	}
	return ids[1:], nil
}

func (s *Server) terminate(ctx context.Context, stop bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.restore(); err != nil {
		return err
	}
	if s.pid == 0 {
		return nil
	}
	ids, err := children(ctx, s.pid)
	if err != nil {
		return err
	}
	if !stop {
		var response struct{ Unloaded *int }
		err = s.Client.call(ctx, conversations+"/unload", struct{}{}, &response)
		// Unloading drops runtime-only LLM settings even when the server survives.
		s.Client.bound = LLM{}
		if err != nil || response.Unloaded == nil {
			stop = true
		}
	}
	if stop {
		if err = syscall.Kill(-s.pid, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
			return err
		}
		ids = append(ids, s.pid)
	}
	for _, id := range ids {
		if err = syscall.Kill(id, syscall.SIGKILL); err != nil && err != syscall.ESRCH {
			return err
		}
	}
	wait, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for _, id := range ids {
		for syscall.Kill(id, 0) != syscall.ESRCH {
			select {
			case <-wait.Done():
				return wait.Err()
			case <-time.After(25 * time.Millisecond):
			}
		}
	}
	if stop {
		s.pid = 0
		return os.Remove(s.pidPath())
	}
	return nil
}
func (s *Server) Stop(ctx context.Context) error { return s.terminate(ctx, true) }
func (s *Server) VerifyExited(ctx context.Context) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.restore(); err != nil {
		return false, err
	}
	return s.pid == 0 || syscall.Kill(s.pid, 0) == syscall.ESRCH, nil
}
func (s *Server) TerminateTools(ctx context.Context, id string) error { return s.terminate(ctx, false) }
func (s *Server) VerifyToolsExited(ctx context.Context, id string) (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.restore(); err != nil {
		return false, err
	}
	if s.pid == 0 {
		return true, nil
	}
	ids, err := children(ctx, s.pid)
	return len(ids) == 0, err
}
