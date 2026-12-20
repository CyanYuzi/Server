package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"ledger-engine/internal/account"
	"ledger-engine/internal/config"
	"ledger-engine/internal/scheduler"
	"ledger-engine/internal/server"
	"ledger-engine/internal/storage"
)

func main() {
	addr := flag.String("addr", ":9090", "TCP 监听地址")
	workers := flag.Int("workers", 4, "后台工作协程数量")
	numAccounts := flag.Int("accounts", 10000, "内存模式下启动预置员工账户数量 (ID: 1..N)")
	batchDelay := flag.Duration("batch-delay", 0, "批处理单账户模拟延迟（如 500us，仅用于手工演示实时抢占，压测保持 0）")
	datPath := flag.String("dat", "", "实验二定长数据文件路径（如 data/accounts.dat）；留空则使用实验一纯内存模式")
	bufferPages := flag.Int("buffer-pages", 4096, "磁盘模式 4KB LRU Buffer Pool 页数（4096 页约 16MB）")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")
	fmt.Println("=======================================================")
	fmt.Println("   LedgerEngine - 高并发实时账务调度与亿级存储服务器")
	fmt.Println("  ", wm.BannerLine())
	fmt.Printf("   Go: %s | %s/%s | CPUs: %d | Workers: %d\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU(), *workers)
	fmt.Println("=======================================================")

	var (
		store     server.LedgerStore
		diskStore *storage.DiskStore
	)

	if *datPath != "" {
		t0 := time.Now()
		ds, err := storage.OpenDiskStore(storage.DiskStoreConfig{
			DataPath:        *datPath,
			BufferPoolPages: *bufferPages,
			SyncWAL:         true,
			WriteThrough:    true,
		})
		if err != nil {
			log.Fatalf("打开磁盘存储引擎失败: %v", err)
		}
		diskStore = ds
		store = ds
		rep := ds.RecoveryReport()
		fmt.Printf("[存储引擎] 磁盘模式 (%s) | 账户数=%d | 稀疏索引=%.2f KB | 布隆过滤器=%.2f KB | WAL恢复=%d条(截断%dB) | 启动耗时=%v\n",
			*datPath, ds.Index().TotalRecords(),
			float64(ds.Index().MemoryBytes())/1024.0,
			float64(ds.BloomMemoryBytes())/1024.0,
			rep.ReplayedEntries, rep.TruncatedBytes, time.Since(t0).Round(time.Millisecond))
	} else {
		memStore := account.NewStore()
		seedAccounts(memStore, *numAccounts)
		store = memStore
		cnt, total := memStore.TotalBalance()
		fmt.Printf("[存储引擎] 内存模式 | 已预置 %d 个账户（含 1179572757、2045514596），初始总资产: %d.%02d 元\n",
			cnt, total/100, total%100)
	}

	schedCfg := scheduler.DefaultConfig()
	schedCfg.WorkerCount = *workers
	sched := scheduler.New(schedCfg)

	srv := server.New(store, sched, *batchDelay)

	// 监听 Ctrl+C / SIGTERM 信号，优雅关闭监听端口、排空调度队列并安全刷盘关库
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-sigCh
		fmt.Println("\n[系统] 收到退出信号，正在优雅关闭服务端并排空任务队列...")
		_ = srv.Close()
		sched.Shutdown()
		if diskStore != nil {
			if err := diskStore.Close(); err != nil {
				fmt.Printf("[警告] 关闭磁盘引擎失败: %v\n", err)
			}
		}
	}()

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
