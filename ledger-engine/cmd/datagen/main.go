package main

import (
	"bufio"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"ledger-engine/internal/config"
	"ledger-engine/internal/storage"
)

// 实验二指导书第 12 页指定的 6 个核心测试账户 ID
var labTargetIDs = []uint32{
	1179572757,
	2045514596,
	2064098435,
	2119601595,
	2011199898,
	2085939837,
}

func main() {
	outPath := flag.String("out", "data/sample_account.csv", "生成的 CSV 文件路径")
	rows := flag.Int("rows", 1_000_000, "生成记录总行数（开发默认 100 万行约 17MB）")
	uniquePool := flag.Int("unique", 600_000, "随机账户 ID 池规模（小于 rows 可自然制造重复账户记录）")
	seed := flag.Int64("seed", 123456789, "随机种子")
	scanID := flag.Uint("scan", 0, "若指定 >0，则跳过生成，直接对 -out 文件执行无索引顺序扫描测速")
	compact := flag.Bool("compact", false, "将 -out CSV 文件执行 64 桶外部归并转换为定长二进制文件 -dat")
	datPath := flag.String("dat", "data/accounts.dat", "归并输出的 16 字节定长数据文件路径")
	buckets := flag.Int("buckets", 64, "外部归并分桶数量")
	lookupID := flag.Uint("lookup", 0, "若指定 >0，使用稀疏索引 + LRU Buffer Pool 查询 -dat 中指定账户并测速")
	lab2 := flag.Bool("lab2", false, "运行实验二第 12~15 页指定 3 组转账、不存在账户拦截与重启持久化测速报告")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")
	fmt.Println("===============================================================")
	fmt.Println("   LedgerEngine DataGen & Baseline - 实验二数据生成与顺序扫描基准")
	fmt.Println("  ", wm.BannerLine())
	fmt.Println("===============================================================")

	if *lab2 {
		runLab2Suite(*datPath)
		return
	}
	if *lookupID > 0 {
		runIndexedLookup(*datPath, uint32(*lookupID))
		return
	}
	if *compact {
		runCompact(*outPath, *datPath, *buckets)
		return
	}
	if *scanID > 0 {
		runScanBenchmark(*outPath, uint32(*scanID))
		return
	}

	if err := generateSampleCSV(*outPath, *rows, *uniquePool, *seed); err != nil {
		fmt.Printf("[错误] 生成 CSV 失败: %v\n", err)
		os.Exit(1)
	}

	// 生成后自动跑两次顺序扫描基准：1 个存在账户 + 1 个不存在账户
	runScanBenchmark(*outPath, labTargetIDs[0])
	runScanBenchmark(*outPath, 1999999999)
}

func generateSampleCSV(outPath string, rows, uniquePool int, seed int64) error {
	if err := os.MkdirAll(filepath.Dir(outPath), 0755); err != nil {
		return err
	}
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer f.Close()

	// 1MB 写缓冲，避免百万次 write() 系统调用
	bw := bufio.NewWriterSize(f, 1024*1024)
	rng := rand.New(rand.NewSource(seed))

	t0 := time.Now()
	buf := make([]byte, 0, 32)

	// 先在文件头、中、尾分散埋入实验指导书指定的 6 个测试账户（每个出现 3 次，验证重复余额累加）
	targetMarks := make(map[int]uint32, len(labTargetIDs)*3)
	for idx, id := range labTargetIDs {
		targetMarks[idx] = id
		targetMarks[rows/2+idx] = id
		if rows-1-idx > 0 {
			targetMarks[rows-1-idx] = id
		}
	}

	for i := 0; i < rows; i++ {
		var id uint32
		if tid, ok := targetMarks[i]; ok {
			id = tid
		} else {
			// 在 [1000000000, 1000000000 + uniquePool) 内采样，制造真实重复账户分布
			id = uint32(1_000_000_000 + rng.Intn(uniquePool))
		}
		balYuan := rng.Intn(262144) // 对齐指导书 C 代码 rand() >> 13 的范围 [0, 262143]

		buf = buf[:0]
		buf = strconv.AppendUint(buf, uint64(id), 10)
		buf = append(buf, ',')
		buf = strconv.AppendInt(buf, int64(balYuan), 10)
		buf = append(buf, '\n')
		if _, err := bw.Write(buf); err != nil {
			return err
		}
	}

	if err := bw.Flush(); err != nil {
		return err
	}
	info, _ := f.Stat()
	fmt.Printf("[生成完成] 文件: %s | 行数: %d | 大小: %.2f MB | 耗时: %v\n",
		outPath, rows, float64(info.Size())/(1024*1024), time.Since(t0).Round(time.Millisecond))
	return nil
}

func runScanBenchmark(csvPath string, targetID uint32) {
	t0 := time.Now()
	res, err := storage.ScanBalanceCSV(csvPath, targetID)
	elapsed := time.Since(t0)
	if err != nil {
		fmt.Printf("[扫描失败] %v\n", err)
		return
	}
	fmt.Printf("[顺序扫描基线] 账户=%d | 存在=%v | 命中行数=%d | 累计余额=%d 元 | 扫描总行数=%d | 耗时=%v\n",
		res.AccountID, res.Found, res.MatchRows, res.BalanceYuan, res.TotalRows, elapsed.Round(time.Microsecond))
}

func runCompact(csvPath, datPath string, buckets int) {
	t0 := time.Now()
	stats, err := storage.CompactCSVToDat(csvPath, datPath, filepath.Dir(datPath), buckets)
	elapsed := time.Since(t0)
	if err != nil {
		fmt.Printf("[归并失败] %v\n", err)
		os.Exit(1)
	}
	fmt.Printf("[归并完成] 输入CSV=%s (%d 行) -> 输出DAT=%s (%d 唯一账户, %.2f MB) | 分桶=%d | 耗时=%v\n",
		csvPath, stats.InputRows, datPath, stats.UniqueAccounts,
		float64(stats.OutputBytes)/(1024*1024), stats.Buckets, elapsed.Round(time.Millisecond))
}

func runIndexedLookup(datPath string, targetID uint32) {
	f, err := os.Open(datPath)
	if err != nil {
		fmt.Printf("[打开失败] %v\n", err)
		os.Exit(1)
	}
	defer f.Close()

	tIdx := time.Now()
	idx, err := storage.BuildSparseIndex(f)
	idxElapsed := time.Since(tIdx)
	if err != nil {
		fmt.Printf("[建索引失败] %v\n", err)
		os.Exit(1)
	}
	bp, err := storage.NewBufferPool(f, 4096)
	if err != nil {
		fmt.Printf("[初始化缓冲池失败] %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("[稀疏索引] 文件=%s | 总账户=%d | 总4KB页=%d | 索引内存=%.2f KB | 建索引耗时=%v\n",
		datPath, idx.TotalRecords(), idx.NumPages(), float64(idx.MemoryBytes())/1024.0, idxElapsed.Round(time.Microsecond))

	for round := 1; round <= 2; round++ {
		t0 := time.Now()
		p, ok := idx.LocatePage(targetID)
		var found bool
		var rec storage.Record
		if ok {
			rec, _, found, err = bp.GetRecord(p, targetID)
			if err != nil {
				fmt.Printf("[查询失败] %v\n", err)
				os.Exit(1)
			}
		}
		elapsed := time.Since(t0)
		label := "首次冷查询(含磁盘ReadAt)"
		if round == 2 {
			label = "二次热查询(命中LRU缓冲池)"
		}
		fmt.Printf("[%s] 账户=%d | 存在=%v | 余额=%d.%02d 元 | 耗时=%v\n",
			label, targetID, found, rec.BalanceCents/100, rec.BalanceCents%100, elapsed)
	}

	st := bp.Stats()
	fmt.Printf("[缓冲池统计] Hits=%d | Misses=%d | HitRate=%.1f%%\n", st.Hits, st.Misses, st.HitRate()*100)
}

// runLab2Suite 执行实验二指导书第 12~15 页指定的 3 组转账、不存在账户查询与重启持久化验收测试。
func runLab2Suite(datPath string) {
	tOpen := time.Now()
	ds, err := storage.OpenDiskStore(storage.DiskStoreConfig{
		DataPath:        datPath,
		BufferPoolPages: 4096,
		SyncWAL:         true,
		WriteThrough:    true,
	})
	openElapsed := time.Since(tOpen)
	if err != nil {
		fmt.Printf("[打开失败] %v\n", err)
		os.Exit(1)
	}

	fmt.Printf("[1. 建立稀疏索引] 文件=%s | 账户数=%d | 4KB页=%d | 索引内存=%.2f KB | 耗时=%v\n",
		datPath, ds.Index().TotalRecords(), ds.Index().NumPages(),
		float64(ds.Index().MemoryBytes())/1024.0, openElapsed.Round(time.Microsecond))

	// 指导书第 12 页指定的 3 组转账（单位换算为分）
	transfers := []struct {
		from, to uint32
		yuan     int64
	}{
		{1179572757, 2045514596, 100},
		{2064098435, 2119601595, 200},
		{2011199898, 2085939837, 300},
	}

	fmt.Println("[2. 指定三次转账测速（含索引定位 + LRU缓存 + WAL fsync + 定长页持久化）]")
	expectedAfter := make(map[uint32]int64, 6)
	for i, tx := range transfers {
		beforeFrom, _ := ds.GetBalance(tx.from)
		beforeTo, _ := ds.GetBalance(tx.to)

		t0 := time.Now()
		afterFrom, afterTo, err := ds.TransferWithBalances(tx.from, tx.to, tx.yuan*100)
		elapsed := time.Since(t0)
		if err != nil {
			fmt.Printf("  (%d) 转账失败 %d->%d (%d元): %v\n", i+1, tx.from, tx.to, tx.yuan, err)
			continue
		}
		expectedAfter[tx.from] = afterFrom
		expectedAfter[tx.to] = afterTo
		fmt.Printf("  (%d) %d -> %d 转账 %d.00 元 | 付款方: %d.%02d->%d.%02d | 收款方: %d.%02d->%d.%02d | 耗时=%v\n",
			i+1, tx.from, tx.to, tx.yuan,
			beforeFrom/100, beforeFrom%100, afterFrom/100, afterFrom%100,
			beforeTo/100, beforeTo%100, afterTo/100, afterTo%100,
			elapsed.Round(time.Microsecond))
	}

	// 查询不存在账户测速
	const missingID uint32 = 1999999999
	tMiss := time.Now()
	_, missErr := ds.GetBalance(missingID)
	missElapsed := time.Since(tMiss)
	fmt.Printf("[3. 不存在账户查询] 账户=%d | 返回=%v | 耗时=%v\n", missingID, missErr, missElapsed)

	st := ds.BufferStats()
	fmt.Printf("[4. 缓冲池统计] Capacity=%d页 | Cached=%d页 | Hits=%d | Misses=%d | HitRate=%.1f%%\n",
		st.Capacity, st.CachedPages, st.Hits, st.Misses, st.HitRate()*100)

	if err := ds.Close(); err != nil {
		fmt.Printf("[关闭失败] %v\n", err)
		os.Exit(1)
	}

	// 重启重开验证持久化一致性
	ds2, err := storage.OpenDiskStore(storage.DiskStoreConfig{DataPath: datPath})
	if err != nil {
		fmt.Printf("[重启重开失败] %v\n", err)
		os.Exit(1)
	}
	defer ds2.Close()

	allMatch := true
	for id, want := range expectedAfter {
		got, err := ds2.GetBalance(id)
		if err != nil || got != want {
			allMatch = false
			fmt.Printf("  [重启校验失败] 账户=%d want=%d got=%d err=%v\n", id, want, got, err)
		}
	}
	if allMatch {
		fmt.Println("[5. 重启持久化校验] [PASS] 全部 6 个涉事账户重启后读取余额与转账结果完全一致！")
	}
}
