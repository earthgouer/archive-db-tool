package infra

import (
	"context"
	"sync"

	"golang.org/x/time/rate"
)

// Limiter 同时限制行数与字节数，取先到者生效。
type Limiter struct {
	mu        sync.Mutex
	rows      *rate.Limiter
	bytes     *rate.Limiter
	baseRows  float64
	baseBytes float64
	fraction  float64
}

// NewLimiter 创建限速器；rowsPerSec 与 mbPerSec 必须为正。
func NewLimiter(rowsPerSec, mbPerSec int) *Limiter {
	rowsBurst := rowsPerSec / 10
	if rowsBurst < 100 {
		rowsBurst = 100
	}
	bytesLimit := mbPerSec * 1024 * 1024
	return &Limiter{
		rows:      rate.NewLimiter(rate.Limit(rowsPerSec), rowsBurst),
		bytes:     rate.NewLimiter(rate.Limit(bytesLimit), 2*bytesLimit),
		baseRows:  float64(rowsPerSec),
		baseBytes: float64(bytesLimit),
		fraction:  1,
	}
}

// Wait 等待 n 行与 bytes 字节的配额。
func (l *Limiter) Wait(ctx context.Context, n int, bytes int64) error {
	if n > 0 {
		if err := waitN(ctx, l.rows, n); err != nil {
			return err
		}
	}
	if bytes > 0 {
		if err := waitN(ctx, l.bytes, int(bytes)); err != nil {
			return err
		}
	}
	return nil
}

// waitN 把超过 burst 的请求拆成多次，否则 WaitN 会永远阻塞。
func waitN(ctx context.Context, lim *rate.Limiter, n int) error {
	burst := lim.Burst()
	if burst <= 0 {
		return nil
	}
	for n > 0 {
		k := n
		if k > burst {
			k = burst
		}
		if err := lim.WaitN(ctx, k); err != nil {
			return err
		}
		n -= k
	}
	return nil
}

// SetFraction 设置相对基准速率的比例（0 < f <= 1），降速立即生效。
func (l *Limiter) SetFraction(f float64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if f <= 0 {
		f = 0.01
	}
	if f > 1 {
		f = 1
	}
	l.fraction = f
	rows := l.baseRows * f
	bytesPerSec := l.baseBytes * f
	if rows < 1 {
		rows = 1
	}
	if bytesPerSec < 1024 {
		bytesPerSec = 1024
	}
	l.rows.SetLimit(rate.Limit(rows))
	l.bytes.SetLimit(rate.Limit(bytesPerSec))
}

// Fraction 返回当前比例。
func (l *Limiter) Fraction() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.fraction
}

// CurrentRowsPerSec 返回当前行速率，便于日志与测试。
func (l *Limiter) CurrentRowsPerSec() float64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return float64(l.rows.Limit())
}
