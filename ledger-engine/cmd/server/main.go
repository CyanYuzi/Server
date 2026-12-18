package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"

	"ledger-engine/internal/account"
	"ledger-engine/internal/config"
	"ledger-engine/internal/scheduler"
	"ledger-engine/internal/server"
)

func main() {
	addr := flag.String("addr", ":9090", "TCP 监听地址")
	workers := flag.Int("workers", 4, "后台工作协程数量")
	numAccounts := flag.Int("accounts", 10000, "启动时预置员工账户数量 (ID: 1..N)")
	batchDelay := flag.Duration("batch-delay", 0, "批处理单账户模拟延迟（如 500us，仅用于手工演示实时抢占，压测保持 0）")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")
	fmt.Println("=======================================================")
	fmt.Println("   LedgerEngine - 高并发实时账务调度服务器 (TCP)")
	fmt.Println("  ", wm.BannerLine())
	fmt.Printf("   Go: %s | %s/%s | CPUs: %d | Workers: %d\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), *workers)
	fmt.Println("=======================================================")

	store := account.NewStore()
	seedAccounts(store, *numAccounts)

	schedCfg := scheduler.DefaultConfig()
	schedCfg.WorkerCount = *workers
	sched := scheduler.New(schedCfg)

	srv := server.New(store, sched, *batchDelay)

	// 监听 Ctrl+C / SIGTERM 信号，优雅关闭监听端口并排空调度队列
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\n[系统] 收到退出信号，正在优雅关闭服务端并排空任务队列...")
		_ = srv.Close()
		sched.Shutdown()
	}()

	cnt, total := store.TotalBalance()
	fmt.Printf("[系统] 已预置 %d 个账户（含示例账户 1179572757、2045514596），初始总资产: %d.%02d 元\n",
		cnt, total/100, total%100)
	fmt.Printf("[系统] TCP 服务已启动，监听地址 %s (batch-delay=%s)\n", *addr, *batchDelay)

	if err := srv.ListenAndServe(*addr); err != nil {
		log.Fatalf("server exited with error: %v", err)
	}
	fmt.Println("[系统] 服务端已安全退出。")
}

// seedAccounts 预置实验指导书示例账户及批量员工账户，方便启动即演示。
func seedAccounts(store *account.Store, n int) {
	_, _ = store.CreateAccount(1179572757, 1_250_000) // 12500.00 元
	_, _ = store.CreateAccount(2045514596, 2_345_600) // 23456.00 元
	for id := uint32(1); id <= uint32(n); id++ {
		_, _ = store.CreateAccount(id, 100_000) // 每户初始 1000.00 元
	}
}
