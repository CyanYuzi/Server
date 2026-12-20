package storage

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"ledger-engine/internal/account"
)

func TestDiskStoreTransferAndPersistence(t *testing.T) {
	datPath := createTestDatFile(t, 600) // IDs: 1000, 1010, 1020... 余额: 100, 200, 300... 分
	walPath := datPath + ".wal"

	ds, err := OpenDiskStore(DiskStoreConfig{
		DataPath:        datPath,
		WALPath:         walPath,
		BufferPoolPages: 4,
		SyncWAL:         true,
		WriteThrough:    true,
	})
	if err != nil {
		t.Fatalf("OpenDiskStore failed: %v", err)
	}

	// ID 1010 初始 200 分，ID 1020 初始 300 分 -> 转账 150 分 -> 1010=50, 1020=450
	fromBal, toBal, err := ds.TransferWithBalances(1010, 1020, 150)
	if err != nil || fromBal != 50 || toBal != 450 {
		t.Fatalf("TransferWithBalances failed: from=%d to=%d err=%v", fromBal, toBal, err)
	}

	// 余额不足拦截
	if _, _, err := ds.TransferWithBalances(1010, 1020, 100); err != account.ErrInsufficientFunds {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}

	// 关闭后重新打开，验证新余额已真实持久化到磁盘
	if err := ds.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	ds2, err := OpenDiskStore(DiskStoreConfig{
		DataPath:        datPath,
		WALPath:         walPath,
		BufferPoolPages: 4,
		SyncWAL:         true,
		WriteThrough:    true,
	})
	if err != nil {
		t.Fatalf("reopen DiskStore failed: %v", err)
	}
	defer ds2.Close()

	b1, _ := ds2.GetBalance(1010)
	b2, _ := ds2.GetBalance(1020)
	if b1 != 50 || b2 != 450 {
		t.Fatalf("persisted balances mismatch: 1010=%d 1020=%d", b1, b2)
	}
}

// TestDiskStoreCrashRecovery 验证实验二选做核心：
// 模拟“付款方已落盘、收款方尚未入账时突然断电崩溃 + WAL 尾部出现半截损坏字节”，
// 重启打开后能自动截断残缺日志、重放已提交转账并恢复全行资金绝对守恒！
func TestDiskStoreCrashRecovery(t *testing.T) {
	datPath := createTestDatFile(t, 600) // ID 1000(页0)=100分, ID 1000+300*10=4000(页1)=30100分
	walPath := filepath.Join(filepath.Dir(datPath), "crash.wal")

	ds, err := OpenDiskStore(DiskStoreConfig{
		DataPath:        datPath,
		WALPath:         walPath,
		BufferPoolPages: 4,
		SyncWAL:         true,
		WriteThrough:    true,
	})
	if err != nil {
		t.Fatalf("OpenDiskStore failed: %v", err)
	}

	const fromID uint32 = 4000 // 第 300 条记录（页 1），初始 30100 分
	const toID uint32 = 1000   // 第 0 条记录（页 0），初始 100 分
	const amount int64 = 10000 // 转账 100.00 元

	// 1. 注入故障：WAL 写入并 fsync 后、仅把付款方扣款落盘到页 1，未写入收款方页 0 即强行中断！
	if _, _, err := ds.transferInternal(fromID, toID, amount, true); err != nil {
		t.Fatalf("transferInternal fault inject failed: %v", err)
	}
	// 直接粗暴关闭文件句柄（不调用正常 Close，绝不 Reset WAL），模拟进程被 kill -9！
	_ = ds.wal.Close()
	_ = ds.file.Close()

	// 2. 故意往 WAL 末尾追加 19 字节乱码，模拟断电瞬间另一笔日志写了一半（Torn Write）
	wf, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		t.Fatalf("open wal for corruption failed: %v", err)
	}
	_, _ = wf.Write([]byte("CORRUPTED_HALF_LOG!"))
	_ = wf.Close()

	// 3. 恢复前先裸读 .dat 文件确认：付款方确实已扣成 20100，但收款方还是旧值 100（数据已处于不一致损坏态！）
	rawFile, _ := os.Open(datPath)
	rawIdx, _ := BuildSparseIndex(rawFile)
	rawBP, _ := NewBufferPool(rawFile, 4)
	pFrom, _ := rawIdx.LocatePage(fromID)
	pTo, _ := rawIdx.LocatePage(toID)
	rFrom, _, _, _ := rawBP.GetRecord(pFrom, fromID)
	rTo, _, _, _ := rawBP.GetRecord(pTo, toID)
	_ = rawFile.Close()
	if rFrom.BalanceCents != 20100 || rTo.BalanceCents != 100 {
		t.Fatalf("expected broken pre-recovery state (from=20100, to=100), got from=%d to=%d",
			rFrom.BalanceCents, rTo.BalanceCents)
	}

	// 4. 模拟断电重启：重新 OpenDiskStore 自动触发 WAL 恢复！
	recovered, err := OpenDiskStore(DiskStoreConfig{
		DataPath:        datPath,
		WALPath:         walPath,
		BufferPoolPages: 4,
		SyncWAL:         true,
		WriteThrough:    true,
	})
	if err != nil {
		t.Fatalf("recovery OpenDiskStore failed: %v", err)
	}
	defer recovered.Close()

	rep := recovered.RecoveryReport()
	if rep.ReplayedEntries != 1 || rep.TruncatedBytes != 19 {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}

	// 5. 验证恢复结果：付款方 20100 分，收款方补全为 10100 分，总资金严丝合缝守恒！
	gotFrom, _ := recovered.GetBalance(fromID)
	gotTo, _ := recovered.GetBalance(toID)
	if gotFrom != 20100 || gotTo != 10100 {
		t.Fatalf("post-recovery balances mismatch: from=%d to=%d (want 20100, 10100)", gotFrom, gotTo)
	}
}

// TestDiskStoreConcurrentTransfers 验证磁盘引擎多协程交叉转账无死锁、无竞态、资金守恒。
func TestDiskStoreConcurrentTransfers(t *testing.T) {
	datPath := createTestDatFile(t, 400)
	ds, err := OpenDiskStore(DiskStoreConfig{
		DataPath:        datPath,
		BufferPoolPages: 4,
		SyncWAL:         false, // 并发压测关闭 fsync 聚焦测并发锁与缓存一致性
		WriteThrough:    false,
		CheckpointEvery: 50,
	})
	if err != nil {
		t.Fatalf("OpenDiskStore failed: %v", err)
	}
	defer ds.Close()

	_, beforeTotal := ds.TotalBalance()

	const workers = 16
	const ops = 40
	var wg sync.WaitGroup
	wg.Add(workers)
	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for i := 0; i < ops; i++ {
				// 选余额较充裕的后段账户互转
				a := uint32(1000 + (200+(w+i)%20)*10)
				b := uint32(1000 + (200+(w+i+1)%20)*10)
				if w%2 == 1 {
					a, b = b, a
				}
				_, _, err := ds.TransferWithBalances(a, b, 50)
				if err != nil && err != account.ErrInsufficientFunds {
					t.Errorf("concurrent disk transfer error: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	_, afterTotal := ds.TotalBalance()
	if afterTotal != beforeTotal {
		t.Fatalf("disk store money conservation violated! before=%d after=%d", beforeTotal, afterTotal)
	}
}
