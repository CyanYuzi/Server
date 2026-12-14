package scheduler

import (
	"sync"
	"sync/atomic"
)

// WorkerSnapshot 记录单个工作协程的实时运行快照（对应实验一加分项 4：运行状态监控）。
type WorkerSnapshot struct {
	WorkerID      int
	State         string // "IDLE" | "REALTIME" | "BATCH" | "STOPPED"
	CurrentTaskID string
	Detail        string
}

// Stats 汇总调度器整体运行状态（供实验菜单“7. 查看系统运行状态”调用）。
type Stats struct {
	RealtimeQueueLen  int
	RealtimeQueueCap  int
	BatchQueueLen     int
	BatchQueueCap     int
	CompletedRealtime uint64
	CompletedBatch    uint64
	Workers           []WorkerSnapshot
}

type workerState struct {
	mu            sync.Mutex
	state         string
	currentTaskID string
	detail        string
}

func (ws *workerState) update(state, taskID, detail string) {
	ws.mu.Lock()
	ws.state = state
	ws.currentTaskID = taskID
	ws.detail = detail
	ws.mu.Unlock()
}

func (ws *workerState) snapshot(id int) WorkerSnapshot {
	ws.mu.Lock()
	defer ws.mu.Unlock()
	return WorkerSnapshot{
		WorkerID:      id,
		State:         ws.state,
		CurrentTaskID: ws.currentTaskID,
		Detail:        ws.detail,
	}
}

// telemetry 统一收拢调度器的状态监控与轨迹日志，避免污染核心调度代码。
type telemetry struct {
	workers        []workerState
	completedRT    atomic.Uint64
	completedBatch atomic.Uint64

	logMu      sync.Mutex
	recentLogs []string
}

func newTelemetry(workerCount int) telemetry {
	t := telemetry{
		workers:    make([]workerState, workerCount),
		recentLogs: make([]string, 0, 128),
	}
	for i := range t.workers {
		t.workers[i].update("IDLE", "-", "等待任务")
	}
	return t
}

func (t *telemetry) appendLog(msg string) {
	t.logMu.Lock()
	defer t.logMu.Unlock()
	if len(t.recentLogs) >= 256 {
		t.recentLogs = t.recentLogs[1:]
	}
	t.recentLogs = append(t.recentLogs, msg)
}

// Stats 获取当前队列长度与所有工作协程的实时状态。
func (s *Scheduler) Stats() Stats {
	workers := make([]WorkerSnapshot, len(s.metrics.workers))
	for i := range s.metrics.workers {
		workers[i] = s.metrics.workers[i].snapshot(i + 1)
	}
	return Stats{
		RealtimeQueueLen:  len(s.realtimeQ),
		RealtimeQueueCap:  cap(s.realtimeQ),
		BatchQueueLen:     len(s.batchQ),
		BatchQueueCap:     cap(s.batchQ),
		CompletedRealtime: s.metrics.completedRT.Load(),
		CompletedBatch:    s.metrics.completedBatch.Load(),
		Workers:           workers,
	}
}

// RecentLogs 返回最近的调度轨迹日志（用于展示实时任务插入批处理执行过程）。
func (s *Scheduler) RecentLogs() []string {
	s.metrics.logMu.Lock()
	defer s.metrics.logMu.Unlock()
	out := make([]string, len(s.metrics.recentLogs))
	copy(out, s.metrics.recentLogs)
	return out
}
