// Package exitcode 定义进程退出码，语义一经发布不得改动。
package exitcode

const (
	OK            = 0
	Generic       = 1  // 未分类错误
	VerifyFailed  = 2  // 校验失败
	Config        = 3  // 配置错误
	Source        = 4  // 源端不可用/权限不足
	Locked        = 5  // 锁冲突
	Disk          = 6  // 磁盘空间不足
	Precondition  = 7  // 前置条件不满足
	Partial       = 8  // 部分失败
	Interrupted   = 9  // 被信号中断
	Unimplemented = 10 // 未实现
)
