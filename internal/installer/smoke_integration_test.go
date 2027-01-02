//go:build integration

package installer

import (
	"os/exec"
	"strings"
	"testing"
)

func TestSandboxScriptFailsClosed(t *testing.T) {
	// Run the generated Bash against a controlled client without requiring a Linux daemon.
	script := strings.NewReplacer("/opt/mylca/baseline", ".", "/etc/mylca/models.yaml", "smoke_test.go", "/etc/ssl/certs/ca-certificates.crt", "smoke_test.go").Replace(sandboxScript("wk-smoke-test"))
	const fixture = `
devenv() { test "$failure" != shell; }
nix() {
  case "$1 $2" in
    'config show') case "$3" in ssl-cert-file) echo smoke_test.go;; sandbox) echo true;; sandbox-fallback) echo false;; esac ;;
    'eval --impure') test "$failure" != https || return 1; echo smoke_test.go ;;
    'hash file') echo sha256-test ;;
    'build --no-link') test "$failure" != sandbox ;;
    *) return 1 ;;
  esac
}
grep() { test "$failure" != content; }
`
	for _, failure := range []string{"", "shell", "https", "content", "sandbox"} {
		out, err := exec.Command("bash", "-c", "failure="+failure+"\n"+fixture+script).CombinedOutput()
		if (err != nil) != (failure != "") {
			t.Fatalf("failure=%q: %v %s", failure, err, out)
		}
	}
}
