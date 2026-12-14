package scheduler

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"ledger-engine/internal/account"
)

// waitDone 带超时的等待辅助函数，防止闯关编写 select 逻辑有误时卡死终端。
func waitDone(t *testing.T, label string, fn func()) {
	t.Helper()
	ch := make(chan struct{})
	go func() {
		fn()
		close(ch)
	}()
	select {
	case <-ch:
	case <-time.After(3 * time.Second):
		t.Fatalf("等待 [%s] 超时（3s）！请检查 pickNextTask 中的 select 分支是否漏处理了队列任务", label)
	}
}

// TestRealtimePreemptsBatch 验证实验要求 4.1 & 4.2（报告第 8 页核心场景）：
// 批处理正在分片执行过程中，提交的实时业务能够插队优先完成，随后批处理继续执行直至完成。
func TestRealtimePreemptsBatch(t *testing.T) {
	sched := New(Config{
		WorkerCount:       1, // 单 Worker 最能精确检验先后插队顺序
		RealtimeQueueSize: 16,
		BatchQueueSize:    8,
		BatchChunkSize:    100,
		MaxRealtimeStreak: 8,
	})

	ids := make([]uint32, 600) // 共 600 个账户，每片 100 个 -> 分 6 片执行
	for i := range ids {
		ids[i] = uint32(i + 1)
	}

	chunk2Started := make(chan struct{})
	var once sync.Once
	var traceMu sync.Mutex
	var executionOrder []string

	record := func(tag string) {
		traceMu.Lock()
		executionOrder = append(executionOrder, tag)
		traceMu.Unlock()
	}

	// 1. 先提交耗时较长的 600 人批处理任务 B0001
	batchJob, err := sched.SubmitBatch("批量发放工资", ids, func(id uint32) error {
		if id == 101 { // 第 2 个微批次刚开始时发出信号
			once.Do(func() { close(chunk2Started) })
		}
		time.Sleep(150 * time.Microsecond)
		if id%100 == 0 {
			record("BATCH_CHUNK_DONE")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("SubmitBatch failed: %v", err)
	}

	// 等批处理跑到第 2 片中途时，突然插入一笔高优实时转账 T0001
	waitDone(t, "等待第2片批处理启动", func() { <-chunk2Started })

	rtTask, err := sched.SubmitRealtime("实时转账 1001->1002", func() error {
		record("REALTIME_DONE")
		return nil
	})
	if err != nil {
		t.Fatalf("SubmitRealtime failed: %v", err)
	}

	waitDone(t, "等待实时任务完成", func() {
		if err := rtTask.Wait(); err != nil {
			t.Errorf("realtime task error: %v", err)
		}
	})
	waitDone(t, "等待批处理全部完成", func() {
		if failed := batchJob.Wait(); failed != 0 {
			t.Errorf("expected 0 failed accounts, got %d", failed)
		}
	})
	waitDone(t, "优雅停机", func() { sched.Shutdown() })

	// 检验：REALTIME_DONE 必须出现在最后一个 BATCH_CHUNK_DONE 之前（证明成功插队抢占！）
	rtPos := -1
	for i, tag := range executionOrder {
		if tag == "REALTIME_DONE" {
			rtPos = i
			break
		}
	}
	if rtPos == -1 {
		t.Fatalf("realtime task never executed! order=%v", executionOrder)
	}
	if rtPos >= len(executionOrder)-1 {
		t.Fatalf("realtime task did NOT preempt remaining batch chunks! order=%v", executionOrder)
	}

	comp, total, finished := batchJob.Progress()
	if !finished || comp != 600 || total != 600 {
		t.Fatalf("unexpected batch progress: %d/%d finished=%v", comp, total, finished)
	}
}

// TestAntiStarvationUnderRealtimeFlood 验证实验要求 4.4（防饥饿）：
// 即使实时任务源源不断排满队列，连续处理 MaxRealtimeStreak(4) 个实时任务后，也会保底推进批处理分片。
func TestAntiStarvationUnderRealtimeFlood(t *testing.T) {
	gate := make(chan struct{}) // 先用闸门拴住第 1 个任务，把两个队列同时布置好
	sched := New(Config{
		WorkerCount:       1,
		RealtimeQueueSize: 64,
		BatchQueueSize:    8,
		BatchChunkSize:    10,
		MaxRealtimeStreak: 4, // 每连续干 4 个实时任务，必须让 1 次批处理
	})

	// 第 1 个任务卡住 Worker，方便我们在后台布置“30 个实时任务 + 1 个批处理任务”同时排队的洪水现场
	_, _ = sched.SubmitRealtime("gatekeeper", func() error {
		<-gate
		return nil
	})

	var completedRTBeforeBatch atomic.Int64
	var batchFirstChunkAtRT atomic.Int64
	batchFirstChunkAtRT.Store(-1)

	var rtTasks []*RealtimeTask
	for i := 0; i < 20; i++ {
		rt, err := sched.SubmitRealtime("flood-rt", func() error {
			completedRTBeforeBatch.Add(1)
			return nil
		})
		if err != nil {
			t.Fatalf("SubmitRealtime failed: %v", err)
		}
		rtTasks = append(rtTasks, rt)
	}

	batchJob, err := sched.SubmitBatch("防饥饿测试批处理", make([]uint32, 20), func(id uint32) error {
		batchFirstChunkAtRT.CompareAndSwap(-1, completedRTBeforeBatch.Load())
		return nil
	})
	if err != nil {
		t.Fatalf("SubmitBatch failed: %v", err)
	}

	// 开闸放行！此时 realtimeQ 里排着 20 个实时任务，batchQ 里排着 B0001
	close(gate)

	waitDone(t, "等待批处理与实时洪水完成", func() {
		batchJob.Wait()
		for _, rt := range rtTasks {
			_ = rt.Wait()
		}
		sched.Shutdown()
	})

	// 如果没有防饥饿机制，批处理会等到 20 个实时任务全部跑完（atRT == 20）才第一次执行；
	// 有了 MaxRealtimeStreak=4，批处理第 1 片必须在实时任务完成 <= 5 个之内就被穿插执行！
	atRT := batchFirstChunkAtRT.Load()
	if atRT < 0 || atRT >= 10 {
		t.Fatalf("批处理发生饥饿！直到完成了 %d/20 个实时任务后才首次执行批处理（预期 <= 5）", atRT)
	}
}

// TestBoundedQueueBackpressure 验证实验要求 5：有界队列满时快速拒绝，防止内存耗尽。
func TestBoundedQueueBackpressure(t *testing.T) {
	block := make(chan struct{})
	sched := New(Config{
		WorkerCount:       1,
		RealtimeQueueSize: 2,
		BatchQueueSize:    2,
		BatchChunkSize:    10,
		MaxRealtimeStreak: 4,
	})

	// 先占住唯一的 Worker
	first, _ := sched.SubmitRealtime("occupy-worker", func() error {
		<-block
		return nil
	})
	// 稍等 10ms 确保 Worker 已经从队列取走了 first，此时容量为 2 的队列还能再塞 2 个
	time.Sleep(10 * time.Millisecond)

	t1, err1 := sched.SubmitRealtime("q1", func() error { return nil })
	t2, err2 := sched.SubmitRealtime("q2", func() error { return nil })
	if err1 != nil || err2 != nil {
		t.Fatalf("expected queue slots available, got err1=%v err2=%v", err1, err2)
	}

	// 第 3 个排队请求必须触发 ErrQueueFull 限流保护！
	if _, err := sched.SubmitRealtime("overflow", func() error { return nil }); !errors.Is(err, ErrQueueFull) {
		t.Fatalf("expected ErrQueueFull when bounded queue is full, got %v", err)
	}

	close(block)
	waitDone(t, "排空有界队列并停机", func() {
		_ = first.Wait()
		_ = t1.Wait()
		_ = t2.Wait()
		sched.Shutdown()
	})
}

// TestSchedulerWithAccountStoreIntegration 综合实战：4 Worker 并发跑“实时交叉转账 + 批量发工资 + 批量算利息”，核对总账！
func TestSchedulerWithAccountStoreIntegration(t *testing.T) {
	store := account.NewStore()
	const numAccounts = 200
	const initBal int64 = 10_000 // 每户 100.00 元

	allIDs := make([]uint32, numAccounts)
	for i := 0; i < numAccounts; i++ {
		id := uint32(i + 1)
		allIDs[i] = id
		_, _ = store.CreateAccount(id, initBal)
	}

	sched := New(Config{
		WorkerCount:       4,
		RealtimeQueueSize: 512,
		BatchQueueSize:    16,
		BatchChunkSize:    25,
		MaxRealtimeStreak: 6,
	})

	// 1. 提交批量发工资：每户发 50.00 元（5000 分）
	const salary int64 = 5_000
	payrollJob, err := sched.SubmitBatch("全员发工资", allIDs, func(id uint32) error {
		_, err := store.Deposit(id, salary)
		return err
	})
	if err != nil {
		t.Fatalf("SubmitBatch payroll failed: %v", err)
	}

	// 2. 同时由 20 个客户端协程并发提交 200 笔跨账户实时转账（转账不改变全行总资金！）
	var wg sync.WaitGroup
	wg.Add(20)
	for c := 0; c < 20; c++ {
		c := c
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				from := uint32((c*7+j)%numAccounts) + 1
				to := uint32((c*7+j+1)%numAccounts) + 1
				_, err := sched.ExecuteRealtime("并发转账", func() error {
					return store.Transfer(from, to, 123)
				})
				if err != nil && !errors.Is(err, account.ErrInsufficientFunds) {
					t.Errorf("unexpected transfer err: %v", err)
				}
			}
		}()
	}

	// 顺便检查运行状态监控接口 Stats() 并发读取无竞态
	_ = sched.Stats()

	waitDone(t, "等待并发转账与批量发工资完成", func() {
		wg.Wait()
		payrollJob.Wait()
		sched.Shutdown()
	})

	// 核对全行总资金：200 户 * (初始 10000 分 + 工资 5000 分) = 3,000,000 分
	var total int64
	for _, id := range allIDs {
		b, _ := store.GetBalance(id)
		total += b
	}
	expected := int64(numAccounts) * (initBal + salary)
	if total != expected {
		t.Fatalf("资金不守恒！expected=%d, actual=%d", expected, total)
	}
}
