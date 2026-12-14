package scheduler

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// Scheduler 实现“有界双队列 + 微批次时间片轮转 + 老化配额防饥饿”并发调度器。
// （任务模型见 task.go，运行监控与日志见 stats.go）
type Scheduler struct {
	cfg Config

	// 核心双队列传送带
	realtimeQ  chan *RealtimeTask
	batchQ     chan *BatchJob
	batchSlots chan struct{} // 限制在途 BatchJob 数 <= cap(batchQ)，保证微批次重入队永不阻塞

	// 优雅停机控制
	submitMu  sync.RWMutex
	closed    bool
	tasksWG   sync.WaitGroup // 追踪已接收但尚未执行完的任务数
	stopCh    chan struct{}  // 关闭该通道可广播唤醒所有空闲 Worker 下班
	workersWG sync.WaitGroup

	// 编号生成与监控面板
	rtSeq    atomic.Uint64
	batchSeq atomic.Uint64
	metrics  telemetry
}

// New 创建调度器并启动后台 Worker 协程池。
func New(cfg Config) *Scheduler {
	cfg = cfg.withDefaults()
	s := &Scheduler{
		cfg:        cfg,
		realtimeQ:  make(chan *RealtimeTask, cfg.RealtimeQueueSize),
		batchQ:     make(chan *BatchJob, cfg.BatchQueueSize),
		batchSlots: make(chan struct{}, cfg.BatchQueueSize),
		stopCh:     make(chan struct{}),
		metrics:    newTelemetry(cfg.WorkerCount),
	}

	for i := 0; i < cfg.WorkerCount; i++ {
		s.workersWG.Add(1)
		go s.workerLoop(i)
	}
	return s
}

// ==================== 剧本 1：前台接单与停机 ====================

// SubmitRealtime 提交一笔高优实时任务（队列满时立即返回 ErrQueueFull 限流）。
func (s *Scheduler) SubmitRealtime(desc string, fn func() error) (*RealtimeTask, error) {
	s.submitMu.RLock()
	if s.closed {
		s.submitMu.RUnlock()
		return nil, ErrSchedulerClosed
	}

	task := &RealtimeTask{
		ID:   fmt.Sprintf("T%04d", s.rtSeq.Add(1)),
		Desc: desc,
		fn:   fn,
		done: make(chan error, 1),
	}

	s.tasksWG.Add(1)
	select {
	case s.realtimeQ <- task:
		s.submitMu.RUnlock()
		return task, nil
	default:
		s.tasksWG.Done()
		s.submitMu.RUnlock()
		return nil, ErrQueueFull
	}
}

// ExecuteRealtime 提交实时任务并同步等待其执行完成。
func (s *Scheduler) ExecuteRealtime(desc string, fn func() error) (string, error) {
	task, err := s.SubmitRealtime(desc, fn)
	if err != nil {
		return "", err
	}
	return task.ID, task.Wait()
}

// SubmitBatch 提交一笔低优批处理任务（如 10,000 账户发工资或算利息）。
func (s *Scheduler) SubmitBatch(desc string, accountIDs []uint32, op func(accountID uint32) error) (*BatchJob, error) {
	s.submitMu.RLock()
	if s.closed {
		s.submitMu.RUnlock()
		return nil, ErrSchedulerClosed
	}

	select {
	case s.batchSlots <- struct{}{}:
	default:
		s.submitMu.RUnlock()
		return nil, ErrQueueFull
	}

	idsCopy := make([]uint32, len(accountIDs))
	copy(idsCopy, accountIDs)

	job := &BatchJob{
		ID:         fmt.Sprintf("B%04d", s.batchSeq.Add(1)),
		Desc:       desc,
		accountIDs: idsCopy,
		op:         op,
		done:       make(chan struct{}),
	}

	if len(idsCopy) == 0 {
		<-s.batchSlots
		close(job.done)
		s.submitMu.RUnlock()
		return job, nil
	}

	s.tasksWG.Add(1)
	s.batchQ <- job
	s.submitMu.RUnlock()
	s.metrics.appendLog(fmt.Sprintf("[%s] 批处理任务已提交: %s (共 %d 个账户)", job.ID, job.Desc, len(idsCopy)))
	return job, nil
}

// Shutdown 优雅停机：拒接新单 -> 等待已入队任务全部清空 -> 广播通知所有 Worker 退出。
func (s *Scheduler) Shutdown() {
	s.submitMu.Lock()
	if s.closed {
		s.submitMu.Unlock()
		return
	}
	s.closed = true
	s.submitMu.Unlock()

	s.tasksWG.Wait()
	close(s.stopCh)
	s.workersWG.Wait()
}

// ==================== 剧本 2：后厨 Worker 循环干活 ====================

func (s *Scheduler) workerLoop(workerIdx int) {
	defer s.workersWG.Done()
	ws := &s.metrics.workers[workerIdx]
	realtimeStreak := 0

	for {
		rt, bj, nextStreak, ok := s.pickNextTask(realtimeStreak)
		if !ok {
			ws.update("STOPPED", "-", "已退出")
			return
		}
		realtimeStreak = nextStreak

		if rt != nil {
			s.runRealtimeTask(ws, rt)
		} else if bj != nil {
			s.runBatchChunk(ws, bj)
		}
		ws.update("IDLE", "-", "等待任务")
	}
}

// pickNextTask 决定 Worker 下一单拿什么活（优先级抢占 + 防饥饿配额的核心决策函数）。
func (s *Scheduler) pickNextTask(realtimeStreak int) (rt *RealtimeTask, bj *BatchJob, nextStreak int, ok bool) {
	// 1. 防饥饿保底：连续执行实时任务达上限时，优先非阻塞检查批处理队列
	if realtimeStreak >= s.cfg.MaxRealtimeStreak {
		select {
		case job := <-s.batchQ:
			return nil, job, 0, true
		default:
		}
	}
	// 2. 实时优先：非阻塞检查高优实时队列
	select {
	case task := <-s.realtimeQ:
		return task, nil, realtimeStreak + 1, true
	default:
	}
	// 3. 空闲等待：两队列均为空时，阻塞等待任一队列来活或停机信号
	select {
	case task := <-s.realtimeQ:
		return task, nil, realtimeStreak + 1, true
	case job := <-s.batchQ:
		return nil, job, 0, true
	case <-s.stopCh:
		return nil, nil, 0, false
	}
}

func (s *Scheduler) runRealtimeTask(ws *workerState, rt *RealtimeTask) {
	ws.update("REALTIME", rt.ID, rt.Desc)
	rt.done <- rt.fn()
	s.metrics.completedRT.Add(1)
	s.metrics.appendLog(fmt.Sprintf("[实时业务 %s] 执行完成: %s", rt.ID, rt.Desc))
	s.tasksWG.Done()
}

func (s *Scheduler) runBatchChunk(ws *workerState, bj *BatchJob) {
	end := bj.cursor + s.cfg.BatchChunkSize
	total := len(bj.accountIDs)
	if end > total {
		end = total
	}

	ws.update("BATCH", bj.ID, fmt.Sprintf("%s (%d/%d)", bj.Desc, bj.cursor, total))

	for i := bj.cursor; i < end; i++ {
		if err := bj.op(bj.accountIDs[i]); err != nil {
			bj.failCount.Add(1)
		}
	}

	bj.cursor = end
	bj.completed.Store(int64(end))
	s.metrics.appendLog(fmt.Sprintf("[批处理 %s] 已完成微批次: %d / %d", bj.ID, end, total))

	// 还没干完整个列表：放回 batchQ 队尾，让 Worker 回到循环顶部优先检查实时队列！
	if bj.cursor < total {
		if len(s.realtimeQ) > 0 {
			s.metrics.appendLog(fmt.Sprintf("[调度抢占] 检测到待处理实时请求，暂停批处理 %s 让出工作协程", bj.ID))
		}
		s.batchQ <- bj
		return
	}

	// 全部切片完成：归还名额并广播完成信号
	s.metrics.completedBatch.Add(1)
	s.metrics.appendLog(fmt.Sprintf("[批处理 %s] 全部执行完成 (%d / %d)", bj.ID, total, total))
	<-s.batchSlots
	close(bj.done)
	s.tasksWG.Done()
}
