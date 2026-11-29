// Package clock 提供可注入的时钟，业务代码不得直接调用 time.Now()。
package clock

import (
	"sync"
	"time"
)

// Clock 是业务代码获取当前时间的唯一入口。
type Clock interface {
	Now() time.Time
}

// Real 是生产环境使用的真实时钟。
type Real struct{}

// Now 返回当前时间。
func (Real) Now() time.Time { return time.Now() }

// Fake 是测试用时钟，可在测试中任意拨动。
type Fake struct {
	mu sync.Mutex
	t  time.Time
}

// NewFake 创建一个停在 t 的假时钟。
func NewFake(t time.Time) *Fake { return &Fake{t: t} }

// Now 返回假时钟当前时间。
func (f *Fake) Now() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.t
}

// Set 把假时钟拨到 t。
func (f *Fake) Set(t time.Time) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = t
}

// Advance 把假时钟向前拨 d。
func (f *Fake) Advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.t = f.t.Add(d)
}
