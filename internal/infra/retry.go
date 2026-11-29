package infra

import (
	"context"
	"fmt"
	"syscall"
	"time"
)

// Retry 以指数退避执行 fn，最多 attempts 次；ctx 取消时立即返回。
func Retry(ctx context.Context, attempts int, base time.Duration, fn func(ctx context.Context) error) error {
	if attempts < 1 {
		attempts = 1
	}
	if base <= 0 {
		base = 500 * time.Millisecond
	}
	var err error
	for i := 0; i < attempts; i++ {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		if err = fn(ctx); err == nil {
			return nil
		}
		if i == attempts-1 {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(base << uint(i)):
		}
	}
	return err
}

// DiskFree 返回 path 所在文件系统的可用字节数。
func DiskFree(path string) (uint64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return 0, fmt.Errorf("读取磁盘空间失败（%s）: %w", path, err)
	}
	return st.Bavail * uint64(st.Bsize), nil
}
