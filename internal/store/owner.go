package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"syscall"
	"time"
)

// LockScheduler serializes scheduler passes across the webhook and cron
// processes without blocking webhook intake or holding a SQLite transaction
// across external requests. Leave the inode in place when releasing the lock.
func (s *Store) LockScheduler(ctx context.Context) (func(), error) {
	f, err := os.OpenFile(s.schedulerLock, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("open scheduler lock: %w", err)
	}
	for ctx.Err() == nil {
		err = syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return func() { _ = f.Close() }, nil
		}
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) {
			_ = f.Close()
			return nil, fmt.Errorf("acquire scheduler lock: %w", err)
		}
		timer := time.NewTimer(50 * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	_ = f.Close()
	return nil, ctx.Err()
}
