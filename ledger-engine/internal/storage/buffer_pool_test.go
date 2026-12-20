package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func createTestDatFile(t *testing.T, count int) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test_accounts.dat")
	f, err := os.Create(path)
	if err != nil {
		t.Fatalf("create dat failed: %v", err)
	}
	defer f.Close()

	var buf [RecordSize]byte
	for i := 0; i < count; i++ {
		// 构造间隔为 10 的递增 ID：1000, 1010, 1020... 方便测试“不存在的中间 ID”
		rec := Record{
			AccountID:    uint32(1000 + i*10),
			BalanceCents: int64((i + 1) * 100),
		}
		EncodeRecord(buf[:], rec)
		if _, err := f.Write(buf[:]); err != nil {
			t.Fatalf("write record failed: %v", err)
		}
	}
	return path
}

func TestSparseIndexAndBufferPoolLookup(t *testing.T) {
	// 700 条记录 = 256 + 256 + 188 -> 跨越 3 个 4KB 页（最后一页不满 4KB）
	datPath := createTestDatFile(t, 700)
	f, err := os.OpenFile(datPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("open dat failed: %v", err)
	}
	defer f.Close()

	idx, err := BuildSparseIndex(f)
	if err != nil {
		t.Fatalf("BuildSparseIndex failed: %v", err)
	}
	if idx.NumPages() != 3 || idx.TotalRecords() != 700 {
		t.Fatalf("unexpected index meta: pages=%d records=%d", idx.NumPages(), idx.TotalRecords())
	}

	// 验证边界页号定位
	if _, ok := idx.LocatePage(999); ok {
		t.Fatalf("expected ID < minID to return ok=false")
	}
	cases := []struct {
		id       uint32
		wantPage int
	}{
		{1000, 0},          // 第 0 页首条
		{1000 + 255*10, 0}, // 第 0 页末条
		{1000 + 256*10, 1}, // 第 1 页首条
		{1000 + 511*10, 1}, // 第 1 页末条
		{1000 + 512*10, 2}, // 第 2 页首条
		{1000 + 699*10, 2}, // 全库末条
		{999999, 2},        // 大于最大 ID，定位到最后一页再由页内二分判不存在
	}
	for _, tc := range cases {
		p, ok := idx.LocatePage(tc.id)
		if !ok || p != tc.wantPage {
			t.Fatalf("LocatePage(%d): got (%d, %v), want (%d, true)", tc.id, p, ok, tc.wantPage)
		}
	}

	bp, err := NewBufferPool(f, 8)
	if err != nil {
		t.Fatalf("NewBufferPool failed: %v", err)
	}

	// 验证所有 700 条记录均能通过“稀疏索引 + LRU 缓冲池”精确查到
	for i := 0; i < 700; i++ {
		id := uint32(1000 + i*10)
		p, ok := idx.LocatePage(id)
		if !ok {
			t.Fatalf("LocatePage(%d) failed", id)
		}
		rec, _, found, err := bp.GetRecord(p, id)
		if err != nil || !found || rec.BalanceCents != int64((i+1)*100) {
			t.Fatalf("GetRecord(%d) failed: rec=%+v found=%v err=%v", id, rec, found, err)
		}
	}

	// 验证不存在的账户（间隙 ID、大于最大 ID）均能正确判 false
	for _, missID := range []uint32{1005, 1000 + 255*10 + 5, 999999} {
		p, ok := idx.LocatePage(missID)
		if ok {
			_, _, found, err := bp.GetRecord(p, missID)
			if err != nil || found {
				t.Fatalf("expected miss for %d, got found=%v err=%v", missID, found, err)
			}
		}
	}

	st := bp.Stats()
	// 700 次存在查询 + 3 次不存在查询，只有 3 页首次加载 Miss，其余 700 次全命中！
	if st.Misses != 3 || st.Hits < 700 {
		t.Fatalf("unexpected cache stats: %+v", st)
	}
}

func TestBufferPoolLRUEvictionAndDirtyFlush(t *testing.T) {
	datPath := createTestDatFile(t, 700) // 共 3 页（0, 1, 2）
	f, err := os.OpenFile(datPath, os.O_RDWR, 0644)
	if err != nil {
		t.Fatalf("open dat failed: %v", err)
	}

	// 容量严格限制为 2 页，强制触发 LRU 淘汰与脏页刷盘
	bp, err := NewBufferPool(f, 2)
	if err != nil {
		t.Fatalf("NewBufferPool failed: %v", err)
	}

	// 1. 读页 0、再读页 1 -> 链表从新到旧：[page 1, page 0]
	rec0, slot0, found, err := bp.GetRecord(0, 1000)
	if err != nil || !found {
		t.Fatalf("read page 0 failed: %v", err)
	}
	if _, _, found, err := bp.GetRecord(1, 1000+256*10); err != nil || !found {
		t.Fatalf("read page 1 failed: %v", err)
	}

	// 2. 修改页 0 的记录（writeThrough=false，仅置 dirty=true），同时把页 0 提升到 MRU -> [page 0, page 1]
	rec0.BalanceCents = 888_888
	if err := bp.UpdateRecord(0, slot0, rec0, false); err != nil {
		t.Fatalf("UpdateRecord page 0 failed: %v", err)
	}

	// 3. 读页 2 -> 容量已满，必须淘汰最久未用的 page 1（保留脏页 page 0） -> [page 2, page 0]
	rec2, slot2, found, err := bp.GetRecord(2, 1000+512*10)
	if err != nil || !found {
		t.Fatalf("read page 2 failed: %v", err)
	}
	rec2.BalanceCents = 999_999
	if err := bp.UpdateRecord(2, slot2, rec2, false); err != nil {
		t.Fatalf("UpdateRecord page 2 failed: %v", err)
	}

	// 4. 再次读页 1 -> 此时淘汰的是脏页 page 0！淘汰时必须自动把 page 0 的 888_888 刷盘！
	if _, _, found, err := bp.GetRecord(1, 1000+256*10); err != nil || !found {
		t.Fatalf("re-read page 1 failed: %v", err)
	}

	st := bp.Stats()
	if st.Evictions != 2 || st.DirtyFlushes != 1 {
		t.Fatalf("expected 2 evictions and 1 dirty flush on eviction, got %+v", st)
	}

	// 5. 停机刷盘剩余脏页（page 2）并关闭文件
	if err := bp.FlushAll(); err != nil {
		t.Fatalf("FlushAll failed: %v", err)
	}
	_ = f.Close()

	// 6. 重新打开文件、新建干净 BufferPool 验证两次修改均已真实持久化到磁盘！
	f2, err := os.Open(datPath)
	if err != nil {
		t.Fatalf("reopen dat failed: %v", err)
	}
	defer f2.Close()

	bp2, err := NewBufferPool(f2, 4)
	if err != nil {
		t.Fatalf("NewBufferPool2 failed: %v", err)
	}
	got0, _, found0, err := bp2.GetRecord(0, 1000)
	if err != nil || !found0 || got0.BalanceCents != 888_888 {
		t.Fatalf("persisted page 0 mismatch: got=%+v found=%v err=%v", got0, found0, err)
	}
	got2, _, found2, err := bp2.GetRecord(2, 1000+512*10)
	if err != nil || !found2 || got2.BalanceCents != 999_999 {
		t.Fatalf("persisted page 2 mismatch: got=%+v found=%v err=%v", got2, found2, err)
	}
}
