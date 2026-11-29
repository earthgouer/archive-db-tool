package scheduler

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// 任务执行状态。
const (
	JobRunning  = "RUNNING"
	JobOK       = "OK"
	JobFailed   = "FAILED"
	JobSkipped  = "SKIPPED"
	JobCrashed  = "CRASHED"
	JobMisfired = "MISFIRED"
)

// JobRecord 是一条调度执行记录。
type JobRecord struct {
	JobName   string    `json:"job_name"`
	FireTime  time.Time `json:"fire_time"`
	RunID     string    `json:"run_id"`
	Status    string    `json:"status"`
	StartedAt time.Time `json:"started_at"`
	ExitCode  int       `json:"exit_code"`
	Error     string    `json:"error,omitempty"`
}

// JobStore 追加写 state/jobs.jsonl。
type JobStore struct {
	path string
}

// NewJobStore 创建任务日志存储。
func NewJobStore(stateDir string) *JobStore {
	return &JobStore{path: filepath.Join(stateDir, "jobs.jsonl")}
}

// Append 追加一条记录。
func (s *JobStore) Append(rec *JobRecord) error {
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("序列化任务记录失败: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return fmt.Errorf("创建任务日志目录失败: %w", err)
	}
	f, err := os.OpenFile(s.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return fmt.Errorf("打开任务日志失败: %w", err)
	}
	defer f.Close()
	if _, err := f.Write(append(data, 0x0a)); err != nil {
		return fmt.Errorf("写入任务日志失败: %w", err)
	}
	return f.Sync()
}

// Tail 返回最后 n 条记录。
func (s *JobStore) Tail(n int) ([]*JobRecord, error) {
	f, err := os.Open(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	defer f.Close()
	var all []*JobRecord
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for sc.Scan() {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var rec JobRecord
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			continue
		}
		cp := rec
		all = append(all, &cp)
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if n > 0 && len(all) > n {
		all = all[len(all)-n:]
	}
	return all, nil
}

// StateStore 保存每个任务的最后触发时刻，用于补跑判定与 status 展示。
type StateStore struct {
	path string
	mu   sync.Mutex
}

// JobState 是单个任务的持久状态。
type JobState struct {
	LastFire   time.Time `json:"last_fire"`
	LastStatus string    `json:"last_status"`
	NextFire   time.Time `json:"next_fire"`
}

// SchedulerState 是 scheduler_state.json 的内容。
type SchedulerState struct {
	Jobs map[string]JobState `json:"jobs"`
}

// NewStateStore 创建状态存储。
func NewStateStore(stateDir string) *StateStore {
	return &StateStore{path: filepath.Join(stateDir, "scheduler_state.json")}
}

// Path 返回状态文件路径。
func (s *StateStore) Path() string { return s.path }

// Load 读取状态，不存在时返回空状态。
func (s *StateStore) Load() (*SchedulerState, error) {
	data, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return &SchedulerState{Jobs: map[string]JobState{}}, nil
		}
		return nil, err
	}
	var st SchedulerState
	if err := json.Unmarshal(data, &st); err != nil {
		return nil, fmt.Errorf("解析调度状态失败: %w", err)
	}
	if st.Jobs == nil {
		st.Jobs = map[string]JobState{}
	}
	return &st, nil
}

// Update 修改单个任务状态并原子落盘。
func (s *StateStore) Update(name string, fn func(*JobState)) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	st, err := s.Load()
	if err != nil {
		return err
	}
	js := st.Jobs[name]
	fn(&js)
	st.Jobs[name] = js
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, append(data, 0x0a), 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}
