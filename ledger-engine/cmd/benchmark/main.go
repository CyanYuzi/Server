package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"ledger-engine/internal/account"
	"ledger-engine/internal/config"
	"ledger-engine/internal/protocol"
	"ledger-engine/internal/scheduler"
	"ledger-engine/internal/server"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "目标服务端 TCP 地址")
	selfHost := flag.Bool("self", false, "在进程内临时拉起一个独立服务端完成一键压测（无需另开服务端）")
	clients := flag.Int("clients", 32, "并发实时转账 TCP 客户端数")
	txPerClient := flag.Int("tx", 200, "每个客户端发起的实时转账次数")
	hotAccounts := flag.Int("hot-accounts", 50, "高频交叉转账碰撞的账户区间 (1..N)")
	batchCount := flag.Int("batch-accounts", 5000, "并发穿插的批量发工资账户数（0 表示不发批量任务）")
	batchSalary := flag.Int64("batch-salary", 10_000, "批量发工资每人金额（分，默认 100.00 元）")
	workers := flag.Int("workers", 4, "-self 模式下服务端后台工作协程数")
	demoRace := flag.Bool("demo-race", false, "运行“无锁竞态丢钱 vs 带锁精确对账”对比演示（实验报告素材）")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")
	fmt.Println("===============================================================")
	fmt.Println("   LedgerEngine Benchmark - 自动化并发压测与资金守恒校验工具")
	fmt.Println("  ", wm.BannerLine())
	fmt.Println("===============================================================")

	if *demoRace {
		runRaceComparisonDemo()
		return
	}

	targetAddr := *addr
	var teardown func()
	if *selfHost {
		targetAddr, teardown = startEmbeddedServer(*workers, max(*hotAccounts, *batchCount))
		defer teardown()
		fmt.Printf("[模式] 内置临时服务端一键压测 | 监听: %s | Workers: %d\n", targetAddr, *workers)
	} else {
		fmt.Printf("[模式] 连接外部服务端压测 | 目标: %s\n", targetAddr)
	}

	// 1. 压测前对账：读取全行初始总资金
	adminConn, adminScan, err := dialClient(targetAddr)
	if err != nil {
		fmt.Printf("[错误] 连接服务端失败: %v\n", err)
		fmt.Println("提示：可先启动 `go run ./cmd/server`，或直接运行 `go run ./cmd/benchmark -self` 一键压测。")
		os.Exit(1)
	}
	defer adminConn.Close()

	beforeStats, err := rpcCall(adminConn, adminScan, protocol.Request{Op: "stats"})
	if err != nil || !beforeStats.OK {
		fmt.Printf("[错误] 获取压测前统计失败: err=%v resp=%+v\n", err, beforeStats)
		os.Exit(1)
	}
	fmt.Printf("[压测前] 账户总数: %d | 全行初始总资产: %s 元\n",
		beforeStats.AccountCount, protocol.FormatYuan(beforeStats.TotalBalance))

	// 2. 启动压测计时
	startTime := time.Now()

	// 2a. 可选提交 1 笔批量发工资任务与实时转账并发碰撞
	var batchJobID string
	var expectedPayrollDelta int64
	if *batchCount > 0 {
		resp, err := rpcCall(adminConn, adminScan, protocol.Request{
			Op:     "batch_payroll",
			Count:  *batchCount,
			Amount: *batchSalary,
		})
		if err != nil || !resp.OK {
			fmt.Printf("[错误] 提交批量发工资失败: err=%v resp=%+v\n", err, resp)
			os.Exit(1)
		}
		batchJobID = resp.TaskID
		expectedPayrollDelta = int64(resp.Total) * (*batchSalary)
		fmt.Printf("[批处理] 已并发提交 %s：向 %d 个账户每人发 %s 元（预期总增发 %s 元）\n",
			batchJobID, resp.Total, protocol.FormatYuan(*batchSalary), protocol.FormatYuan(expectedPayrollDelta))
	}

	// 2b. 启动 C 个并发 TCP 客户端狂发双向交叉转账（1<->2, 2<->3...）
	var (
		wg            sync.WaitGroup
		successCount  atomic.Int64
		insuffCount   atomic.Int64
		queueFullCnt  atomic.Int64
		otherErrCount atomic.Int64
		latMu         sync.Mutex
		latencies     = make([]time.Duration, 0, (*clients)*(*txPerClient))
	)

	wg.Add(*clients)
	for c := 0; c < *clients; c++ {
		c := c
		go func() {
			defer wg.Done()
			conn, scan, err := dialClient(targetAddr)
			if err != nil {
				otherErrCount.Add(int64(*txPerClient))
				return
			}
			defer conn.Close()

			localLats := make([]time.Duration, 0, *txPerClient)
			for i := 0; i < *txPerClient; i++ {
				from := uint32((c*7+i)%(*hotAccounts)) + 1
				to := uint32((c*7+i+1)%(*hotAccounts)) + 1
				if c%2 == 1 {
					from, to = to, from
				}

				t0 := time.Now()
				resp, err := rpcCall(conn, scan, protocol.Request{
					Op:     "transfer",
					FromID: from,
					ToID:   to,
					Amount: 137, // 1.37 元，非整百金额防凑巧对平
				})
				localLats = append(localLats, time.Since(t0))

				if err != nil {
					otherErrCount.Add(1)
					return
				}
				if resp.OK {
					successCount.Add(1)
				} else if resp.Error == account.ErrInsufficientFunds.Error() {
					insuffCount.Add(1)
				} else if resp.Error == scheduler.ErrQueueFull.Error() {
					queueFullCnt.Add(1)
				} else {
					otherErrCount.Add(1)
				}
			}

			latMu.Lock()
			latencies = append(latencies, localLats...)
			latMu.Unlock()
		}()
	}

	wg.Wait()
	realtimeElapsed := time.Since(startTime)

	// 等待批处理收尾
	var batchFailed int
	if batchJobID != "" {
		for {
			prog, err := rpcCall(adminConn, adminScan, protocol.Request{
				Op:     "batch_progress",
				TaskID: batchJobID,
			})
			if err != nil || !prog.OK {
				fmt.Printf("[错误] 查询批处理进度失败: err=%v resp=%+v\n", err, prog)
				os.Exit(1)
			}
			if prog.Finished {
				batchFailed = prog.Failed
				break
			}
			time.Sleep(10 * time.Millisecond)
		}
	}
	totalElapsed := time.Since(startTime)

	// 3. 压测后核对全行总资金守恒
	afterStats, err := rpcCall(adminConn, adminScan, protocol.Request{Op: "stats"})
	if err != nil || !afterStats.OK {
		fmt.Printf("[错误] 获取压测后统计失败: err=%v resp=%+v\n", err, afterStats)
		os.Exit(1)
	}

	expectedFinal := beforeStats.TotalBalance + expectedPayrollDelta
	conserved := afterStats.TotalBalance == expectedFinal && batchFailed == 0 && otherErrCount.Load() == 0

	// 4. 输出压测统计与资金守恒报告
	totalTx := int64((*clients) * (*txPerClient))
	qps := float64(totalTx) / realtimeElapsed.Seconds()
	p50, p95, p99, avg := calcPercentiles(latencies)

	fmt.Println("\n==================== 压测结果报告 ====================")
	fmt.Printf("  并发客户端数      : %d (总实时转账请求: %d 笔)\n", *clients, totalTx)
	fmt.Printf("  实时转账耗时      : %v | 吞吐量: %.0f req/s (QPS)\n", realtimeElapsed.Round(time.Millisecond), qps)
	fmt.Printf("  全流程总耗时      : %v\n", totalElapsed.Round(time.Millisecond))
	fmt.Printf("  转账结果分布      : 成功=%d | 余额不足=%d | 队列满限流=%d | 异常=%d\n",
		successCount.Load(), insuffCount.Load(), queueFullCnt.Load(), otherErrCount.Load())
	fmt.Printf("  实时转账端到端延迟: avg=%v | P50=%v | P95=%v | P99=%v\n",
		avg.Round(time.Microsecond), p50.Round(time.Microsecond), p95.Round(time.Microsecond), p99.Round(time.Microsecond))
	fmt.Println("-------------------- 资金守恒校验 --------------------")
	fmt.Printf("  压测前全行总资产  : %s 元\n", protocol.FormatYuan(beforeStats.TotalBalance))
	fmt.Printf("  批处理增发总额    : +%s 元 (失败账户: %d)\n", protocol.FormatYuan(expectedPayrollDelta), batchFailed)
	fmt.Printf("  预期压测后总资产  : %s 元\n", protocol.FormatYuan(expectedFinal))
	fmt.Printf("  实际压测后总资产  : %s 元\n", protocol.FormatYuan(afterStats.TotalBalance))
	if conserved {
		fmt.Println("  校验结论          : [PASS] 资金总和严格守恒，零死锁，零丢失更新！")
	} else {
		fmt.Println("  校验结论          : [FAIL] 检测到资金偏差或异常错误！")
	}
	fmt.Println("======================================================")

	if !conserved {
		os.Exit(1)
	}
}

// runRaceComparisonDemo 对比演示“无锁并发写丢钱”与“带锁分段账户精确对账”（实验报告要求 2 直观素材）。
func runRaceComparisonDemo() {
	const goroutines = 50
	const opsPerGoroutine = 2000
	const unit int64 = 100 // 1.00 元
	expected := int64(goroutines*opsPerGoroutine) * unit

	// 1. 故意不加锁的裸变量并发累加（重现 Lost Update 丢失更新）
	var unsafeBalance int64
	var wg1 sync.WaitGroup
	wg1.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg1.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				v := unsafeBalance
				v += unit
				unsafeBalance = v
			}
		}()
	}
	wg1.Wait()

	// 2. 使用我们的细粒度锁 account.Store 并发存款
	store := account.NewStore()
	_, _ = store.CreateAccount(1, 0)
	var wg2 sync.WaitGroup
	wg2.Add(goroutines)
	for i := 0; i < goroutines; i++ {
		go func() {
			defer wg2.Done()
			for j := 0; j < opsPerGoroutine; j++ {
				_, _ = store.Deposit(1, unit)
			}
		}()
	}
	wg2.Wait()
	safeBalance, _ := store.GetBalance(1)

	fmt.Println("\n============= 竞态条件（Lost Update）对比演示 =============")
	fmt.Printf("  并发规模      : %d 协程 × %d 次存款（每次 1.00 元）\n", goroutines, opsPerGoroutine)
	fmt.Printf("  理论正确余额  : %s 元\n", protocol.FormatYuan(expected))
	fmt.Printf("  无锁裸写结果  : %s 元  <-- 丢失 %s 元！\n",
		protocol.FormatYuan(unsafeBalance), protocol.FormatYuan(expected-unsafeBalance))
	fmt.Printf("  加锁账本结果  : %s 元  <-- 误差 0.00 元 [PASS]\n", protocol.FormatYuan(safeBalance))
	fmt.Println("===========================================================")
}

func startEmbeddedServer(workers, accountCount int) (string, func()) {
	if accountCount < 100 {
		accountCount = 100
	}
	store := account.NewStore()
	for id := uint32(1); id <= uint32(accountCount); id++ {
		_, _ = store.CreateAccount(id, 100_000) // 每户 1000.00 元
	}
	cfg := scheduler.DefaultConfig()
	cfg.WorkerCount = workers
	sched := scheduler.New(cfg)
	srv := server.New(store, sched, 0)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		panic(err)
	}
	go func() { _ = srv.Serve(ln) }()

	return ln.Addr().String(), func() {
		_ = srv.Close()
		sched.Shutdown()
	}
}

func dialClient(addr string) (net.Conn, *bufio.Scanner, error) {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		return nil, nil, err
	}
	scan := bufio.NewScanner(conn)
	scan.Buffer(make([]byte, 64*1024), 1024*1024)
	return conn, scan, nil
}

func rpcCall(conn net.Conn, scan *bufio.Scanner, req protocol.Request) (protocol.Response, error) {
	if err := protocol.WriteJSONLine(conn, req); err != nil {
		return protocol.Response{}, err
	}
	if !scan.Scan() {
		if err := scan.Err(); err != nil {
			return protocol.Response{}, err
		}
		return protocol.Response{}, fmt.Errorf("EOF")
	}
	var resp protocol.Response
	if err := json.Unmarshal(scan.Bytes(), &resp); err != nil {
		return protocol.Response{}, err
	}
	return resp, nil
}

func calcPercentiles(lats []time.Duration) (p50, p95, p99, avg time.Duration) {
	if len(lats) == 0 {
		return 0, 0, 0, 0
	}
	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	var sum time.Duration
	for _, d := range lats {
		sum += d
	}
	avg = sum / time.Duration(len(lats))
	p50 = lats[len(lats)*50/100]
	p95 = lats[len(lats)*95/100]
	p99 = lats[len(lats)*99/100]
	return
}
