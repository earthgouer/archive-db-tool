package infra

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// ErrLocked 表示已有实例持有锁。
var ErrLocked = errors.New("已有实例在运行")

// Lock 是进程级文件锁。
type Lock struct {
	path string
	f    *os.File
}

// TableLockPath 返回 table+month 的锁文件路径。
func TableLockPath(stateDir, table, month string) string {
	return filepath.Join(stateDir, "locks", table+"_"+month+".lock")
}

// Acquire 非阻塞获取排他锁；已被占用时返回 ErrLocked。
func Acquire(path string) (*Lock, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, fmt.Errorf("创建锁目录失败: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("打开锁文件 %s 失败: %w", path, err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, ErrLocked
		}
		return nil, fmt.Errorf("获取锁 %s 失败: %w", path, err)
	}
	if err := f.Truncate(0); err == nil {
		fmt.Fprintf(f, "%d\n", os.Getpid())
	}
	return &Lock{path: path, f: f}, nil
}

// Release 释放锁并删除锁文件。
func (l *Lock) Release() error {
	if l.f == nil {
		return nil
	}
	err1 := syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
	err2 := l.f.Close()
	l.f = nil
	if removeErr := os.Remove(l.path); removeErr != nil && !os.IsNotExist(removeErr) && err1 == nil && err2 == nil {
		return removeErr
	}
	if err1 != nil {
		return err1
	}
	return err2
}
