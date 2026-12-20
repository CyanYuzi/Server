package storage

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"sync"
	"sync/atomic"

	"ledger-engine/internal/account"
)

const lockStripes = 256

// DiskStoreConfig 配置磁盘存储引擎参数。
type DiskStoreConfig struct {
	DataPath        string // 定长数据文件路径（accounts.dat）
	WALPath         string // 预写日志路径（为空时默认 DataPath + ".wal"）
	BufferPoolPages int    // LRU 4KB 缓冲池容量（默认 4096 页 = 16MB）
	SyncWAL         bool   // 每次写 WAL 是否执行 fsync（确保崩溃不丢已提交事务）
	WriteThrough    bool   // 修改数据页后是否立即写回数据文件
	CheckpointEvery uint64 // 每累计多少笔写操作触发一次自动 Checkpoint（默认 1024）
	DisableBloom    bool   // 默认启用布隆过滤器；设为 true 可关闭用于性能对比测试
}

// RecoveryReport 记录启动打开引擎时的 WAL 崩溃恢复统计。
type RecoveryReport struct {
	ReplayedEntries int
	TruncatedBytes  int64
}

// DiskStore 融合“布隆过滤器 + 零GC稀疏索引 + 4KB LRU缓冲池 + CRC32 WAL预写日志 + 256分段账户锁”，
// 并完整实现与实验一 server.LedgerStore 相同的账务接口。
type DiskStore struct {
	cfg   DiskStoreConfig
	file  *os.File
	index *SparseIndex
	bloom *BloomFilter
	bp    *BufferPool
	wal   *WAL

	locks [lockStripes]sync.Mutex // 按 stripeIdx 升序加锁防并发转账死锁

	// cpMu 保护 WAL Checkpoint 与普通写事务的并发安全：
	// 普通写事务持有 RLock（可高并发并行）；Checkpoint 持有 Lock 独占瞬间完成 FlushAll + wal.Reset，
	// 彻底消除“FlushAll 与 wal.Reset 之间新提交事务日志被误清”的并发竞态窗口。
	cpMu          sync.RWMutex
	writesSinceCP atomic.Uint64

	totalBalance atomic.Int64 // O(1) 实时维护全库总余额，避免亿级数据查监控卡盘
	recovery     RecoveryReport
}

// OpenDiskStore 打开定长账户数据文件，单趟构建稀疏索引与布隆过滤器、初始化 LRU 缓冲池并自动执行 WAL 崩溃恢复。
func OpenDiskStore(cfg DiskStoreConfig) (*DiskStore, error) {
	if cfg.DataPath == "" {
		return nil, fmt.Errorf("storage: DataPath is required")
	}
	if cfg.WALPath == "" {
		cfg.WALPath = cfg.DataPath + ".wal"
	}
	if cfg.BufferPoolPages <= 0 {
		cfg.BufferPoolPages = 4096
	}
	if cfg.CheckpointEvery == 0 {
		cfg.CheckpointEvery = 1024
	}

	f, err := os.OpenFile(cfg.DataPath, os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}

	idx, bloom, initTotal, err := BuildIndexAndMeta(f, !cfg.DisableBloom)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	bp, err := NewBufferPool(f, cfg.BufferPoolPages)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	wal, err := OpenWAL(cfg.WALPath, cfg.SyncWAL)
	if err != nil {
		_ = f.Close()
		return nil, err
	}

	ds := &DiskStore{
		cfg:   cfg,
		file:  f,
		index: idx,
		bloom: bloom,
		bp:    bp,
		wal:   wal,
	}
	ds.totalBalance.Store(initTotal)

	if err := ds.recoverFromWAL(); err != nil {
		_ = wal.Close()
		_ = f.Close()
		return nil, err
	}
	return ds, nil
}

// recoverFromWAL 在启动时重放未 Checkpoint 的已提交 WAL 记录并截断损坏尾部。
func (ds *DiskStore) recoverFromWAL() error {
	entries, truncated, err := ds.wal.Replay()
	if err != nil {
		return err
	}
	ds.recovery = RecoveryReport{
		ReplayedEntries: len(entries),
		TruncatedBytes:  truncated,
	}
	if len(entries) == 0 {
		return nil
	}

	for _, e := range entries {
		if err := ds.applyRecoveredBalance(e.FromID, e.NewFromBal); err != nil {
			return fmt.Errorf("wal replay fromID=%d failed: %w", e.FromID, err)
		}
		if e.OpType == WALOpTransfer {
			if err := ds.applyRecoveredBalance(e.ToID, e.NewToBal); err != nil {
				return fmt.Errorf("wal replay toID=%d failed: %w", e.ToID, err)
			}
		}
	}

	// 所有重放结果刷盘持久化后，安全清空 WAL 完成 Checkpoint
	if err := ds.bp.FlushAll(); err != nil {
		return err
	}
	return ds.wal.Reset()
}

func (ds *DiskStore) applyRecoveredBalance(id uint32, newBal int64) error {
	p, ok := ds.index.LocatePage(id)
	if !ok {
		return account.ErrAccountNotFound
	}
	rec, slot, found, err := ds.bp.GetRecord(p, id)
	if err != nil {
		return err
	}
	if !found {
		return account.ErrAccountNotFound
	}
	delta := newBal - rec.BalanceCents
	rec.BalanceCents = newBal
	if err := ds.bp.UpdateRecord(p, slot, rec, false); err != nil {
		return err
	}
	ds.totalBalance.Add(delta)
	return nil
}

// RecoveryReport 返回启动时 WAL 崩溃恢复的统计结果。
func (ds *DiskStore) RecoveryReport() RecoveryReport {
	return ds.recovery
}

// Index 返回底层稀疏索引引用（用于查询总记录数与内存占用）。
func (ds *DiskStore) Index() *SparseIndex {
	return ds.index
}

// BloomMemoryBytes 返回布隆过滤器占用的内存字节数（未启用时为 0）。
func (ds *DiskStore) BloomMemoryBytes() int {
	if ds.bloom == nil {
		return 0
	}
	return ds.bloom.MemoryBytes()
}

// BufferStats 返回 LRU 缓冲池命中率与淘汰统计。
func (ds *DiskStore) BufferStats() BufferStats {
	return ds.bp.Stats()
}

// Close 优雅停机：独占 Checkpoint 锁 -> 刷回所有脏页 + fsync -> 清空 WAL -> 关闭文件。
func (ds *DiskStore) Close() error {
	ds.cpMu.Lock()
	defer ds.cpMu.Unlock()

	var firstErr error
	if err := ds.bp.FlushAll(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := ds.wal.Reset(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := ds.wal.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if err := ds.file.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	return firstErr
}

// lockStripe 锁定单个账户对应的分段锁。
func (ds *DiskStore) lockStripe(id uint32) func() {
	s := id & (lockStripes - 1)
	ds.locks[s].Lock()
	return func() { ds.locks[s].Unlock() }
}

// lockTwoStripes 按分段下标升序锁定两个账户（若映射到同一分段仅锁一次，杜绝自锁和循环等待死锁）。
func (ds *DiskStore) lockTwoStripes(id1, id2 uint32) func() {
	s1 := id1 & (lockStripes - 1)
	s2 := id2 & (lockStripes - 1)
	if s1 == s2 {
		ds.locks[s1].Lock()
		return func() { ds.locks[s1].Unlock() }
	}
	if s1 < s2 {
		ds.locks[s1].Lock()
		ds.locks[s2].Lock()
		return func() {
			ds.locks[s2].Unlock()
			ds.locks[s1].Unlock()
		}
	}
	ds.locks[s2].Lock()
	ds.locks[s1].Lock()
	return func() {
		ds.locks[s1].Unlock()
		ds.locks[s2].Unlock()
	}
}

func (ds *DiskStore) lookupRecord(id uint32) (pageID int, slot int, rec Record, err error) {
	// 1. 布隆过滤器 O(1) 零磁盘 I/O 快速拦截不存在账户
	if ds.bloom != nil && !ds.bloom.MayContain(id) {
		return 0, -1, Record{}, account.ErrAccountNotFound
	}
	// 2. 零 GC 稀疏内存索引二分定位 4KB 页号
	p, ok := ds.index.LocatePage(id)
	if !ok {
		return 0, -1, Record{}, account.ErrAccountNotFound
	}
	// 3. LRU Buffer Pool 获取 4KB 页并页内二分
	r, sl, found, err := ds.bp.GetRecord(p, id)
	if err != nil {
		return 0, -1, Record{}, err
	}
	if !found {
		return 0, -1, Record{}, account.ErrAccountNotFound
	}
	return p, sl, r, nil
}

// maybeCheckpoint 在写操作达到阈值时，持独占写锁安全刷脏页并截断 WAL。
// 必须在释放账户分段锁和 cpMu.RLock() 之后调用，防止锁顺序反转死锁。
func (ds *DiskStore) maybeCheckpoint() {
	if ds.writesSinceCP.Add(1)%ds.cfg.CheckpointEvery != 0 {
		return
	}
	if !ds.cpMu.TryLock() {
		return
	}
	defer ds.cpMu.Unlock()
	if err := ds.bp.FlushAll(); err == nil {
		_ = ds.wal.Reset()
	}
}

// GetBalance 查询指定账户余额（布隆过滤器 -> 稀疏索引二分 -> LRU 缓冲池 -> 页内二分）。
func (ds *DiskStore) GetBalance(id uint32) (int64, error) {
	unlock := ds.lockStripe(id)
	defer unlock()

	_, _, rec, err := ds.lookupRecord(id)
	if err != nil {
		return 0, err
	}
	return rec.BalanceCents, nil
}

// Deposit 向指定账户存款（先写 WAL + fsync，再更新缓冲页）。
func (ds *DiskStore) Deposit(id uint32, amount int64) (int64, error) {
	if amount <= 0 {
		return 0, account.ErrInvalidAmount
	}

	var newBal int64
	err := func() error {
		ds.cpMu.RLock()
		defer ds.cpMu.RUnlock()

		unlock := ds.lockStripe(id)
		defer unlock()

		p, slot, rec, err := ds.lookupRecord(id)
		if err != nil {
			return err
		}
		rec.BalanceCents += amount

		if _, err := ds.wal.Append(WALEntry{
			OpType:     WALOpSingle,
			FromID:     id,
			NewFromBal: rec.BalanceCents,
		}); err != nil {
			return err
		}
		if err := ds.bp.UpdateRecord(p, slot, rec, ds.cfg.WriteThrough); err != nil {
			return err
		}
		ds.totalBalance.Add(amount)
		newBal = rec.BalanceCents
		return nil
	}()
	if err != nil {
		return 0, err
	}

	ds.maybeCheckpoint()
	return newBal, nil
}

// Withdraw 从指定账户取款（先查余额 -> 先写 WAL + fsync -> 再更新缓冲页）。
func (ds *DiskStore) Withdraw(id uint32, amount int64) (int64, error) {
	if amount <= 0 {
		return 0, account.ErrInvalidAmount
	}

	var newBal int64
	err := func() error {
		ds.cpMu.RLock()
		defer ds.cpMu.RUnlock()

		unlock := ds.lockStripe(id)
		defer unlock()

		p, slot, rec, err := ds.lookupRecord(id)
		if err != nil {
			return err
		}
		if rec.BalanceCents < amount {
			newBal = rec.BalanceCents
			return account.ErrInsufficientFunds
		}
		rec.BalanceCents -= amount

		if _, err := ds.wal.Append(WALEntry{
			OpType:     WALOpSingle,
			FromID:     id,
			NewFromBal: rec.BalanceCents,
		}); err != nil {
			return err
		}
		if err := ds.bp.UpdateRecord(p, slot, rec, ds.cfg.WriteThrough); err != nil {
			return err
		}
		ds.totalBalance.Add(-amount)
		newBal = rec.BalanceCents
		return nil
	}()
	if err != nil {
		return newBal, err
	}

	ds.maybeCheckpoint()
	return newBal, nil
}

// TransferWithBalances 原子执行磁盘跨账户转账（按分段升序加锁 -> 先写 WAL + fsync -> 再改双方数据页）。
func (ds *DiskStore) TransferWithBalances(fromID, toID uint32, amount int64) (int64, int64, error) {
	return ds.transferInternal(fromID, toID, amount, false)
}

// transferInternal 支持测试注入“扣款落盘后、收款入账前突然断电崩溃”故障场景。
func (ds *DiskStore) transferInternal(fromID, toID uint32, amount int64, simulateCrashAfterFrom bool) (int64, int64, error) {
	if amount <= 0 {
		return 0, 0, account.ErrInvalidAmount
	}
	if fromID == toID {
		return 0, 0, account.ErrSameAccount
	}

	var fromBal, toBal int64
	err := func() error {
		ds.cpMu.RLock()
		defer ds.cpMu.RUnlock()

		unlock := ds.lockTwoStripes(fromID, toID)
		defer unlock()

		fromPage, fromSlot, fromRec, err := ds.lookupRecord(fromID)
		if err != nil {
			return err
		}
		toPage, toSlot, toRec, err := ds.lookupRecord(toID)
		if err != nil {
			return err
		}
		if fromRec.BalanceCents < amount {
			fromBal, toBal = fromRec.BalanceCents, toRec.BalanceCents
			return account.ErrInsufficientFunds
		}

		fromRec.BalanceCents -= amount
		toRec.BalanceCents += amount

		// Write-Ahead Logging 核心铁律：修改任何数据页之前，必须先把转账新余额写入 WAL 并 fsync！
		if _, err := ds.wal.Append(WALEntry{
			OpType:     WALOpTransfer,
			FromID:     fromID,
			NewFromBal: fromRec.BalanceCents,
			ToID:       toID,
			NewToBal:   toRec.BalanceCents,
		}); err != nil {
			return err
		}

		if err := ds.bp.UpdateRecord(fromPage, fromSlot, fromRec, ds.cfg.WriteThrough); err != nil {
			return err
		}
		if simulateCrashAfterFrom {
			_ = ds.bp.FlushAll()
			fromBal, toBal = fromRec.BalanceCents, toRec.BalanceCents
			return nil
		}

		if err := ds.bp.UpdateRecord(toPage, toSlot, toRec, ds.cfg.WriteThrough); err != nil {
			return err
		}
		fromBal, toBal = fromRec.BalanceCents, toRec.BalanceCents
		return nil
	}()
	if err != nil {
		return fromBal, toBal, err
	}

	if !simulateCrashAfterFrom {
		ds.maybeCheckpoint()
	}
	return fromBal, toBal, nil
}

// ApplyInterest 对指定账户按万分比基点利率原子计息并持久化。
func (ds *DiskStore) ApplyInterest(id uint32, rateBps int64) (int64, int64, error) {
	if rateBps <= 0 {
		return 0, 0, account.ErrInvalidRate
	}

	var interest, newBal int64
	err := func() error {
		ds.cpMu.RLock()
		defer ds.cpMu.RUnlock()

		unlock := ds.lockStripe(id)
		defer unlock()

		p, slot, rec, err := ds.lookupRecord(id)
		if err != nil {
			return err
		}
		interest = (rec.BalanceCents * rateBps) / 10000
		rec.BalanceCents += interest

		if _, err := ds.wal.Append(WALEntry{
			OpType:     WALOpSingle,
			FromID:     id,
			NewFromBal: rec.BalanceCents,
		}); err != nil {
			return err
		}
		if err := ds.bp.UpdateRecord(p, slot, rec, ds.cfg.WriteThrough); err != nil {
			return err
		}
		ds.totalBalance.Add(interest)
		newBal = rec.BalanceCents
		return nil
	}()
	if err != nil {
		return 0, 0, err
	}

	ds.maybeCheckpoint()
	return interest, newBal, nil
}

// SampleIDs 顺序批量从有序数据文件头部读取前 n 个账户 ID（避免 n 次独立 ReadAt 系统调用）。
func (ds *DiskStore) SampleIDs(n int) []uint32 {
	total := int(ds.index.TotalRecords())
	if n <= 0 || n > total {
		n = total
	}
	if n == 0 {
		return nil
	}

	f, err := os.Open(ds.cfg.DataPath)
	if err != nil {
		return nil
	}
	defer f.Close()

	br := bufio.NewReaderSize(f, 256*1024)
	ids := make([]uint32, 0, n)
	var buf [RecordSize]byte
	for i := 0; i < n; i++ {
		if _, err := io.ReadFull(br, buf[:]); err != nil {
			break
		}
		ids = append(ids, DecodeRecord(buf[:]).AccountID)
	}
	return ids
}

// TotalBalance O(1) 纳秒级返回当前全库账户总数与总余额（2 亿条数据下依然瞬时响应）。
func (ds *DiskStore) TotalBalance() (int, int64) {
	return int(ds.index.TotalRecords()), ds.totalBalance.Load()
}
