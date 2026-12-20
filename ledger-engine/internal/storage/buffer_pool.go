package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
)

// BufferStats 记录 LRU 缓冲池的命中率与淘汰统计（用于实验二报告性能分析）。
type BufferStats struct {
	Capacity    int
	CachedPages int
	Hits        uint64
	Misses      uint64
	Evictions   uint64
	DirtyFlushes uint64
}

// HitRate 返回缓冲池命中率（0.0 ~ 1.0）。
func (s BufferStats) HitRate() float64 {
	total := s.Hits + s.Misses
	if total == 0 {
		return 0
	}
	return float64(s.Hits) / float64(total)
}

// pageFrame 是 LRU 双向链表中的单个 4KB 页缓存节点。
type pageFrame struct {
	pageID     int
	data       [PageSize]byte
	validBytes int  // 本页有效字节数（最后一页可能不足 4096 字节）
	dirty      bool // 自加载或上次刷盘以来是否被修改过

	prev *pageFrame
	next *pageFrame
}

// BufferPool 实现固定容量的 4KB 磁盘页 LRU 缓冲池（双向链表 + 哈希表）。
type BufferPool struct {
	mu       sync.Mutex
	file     *os.File
	fileSize int64
	capacity int

	pages map[int]*pageFrame
	head  *pageFrame // 哨兵头节点：head.next 为最近最常访问（MRU）的页
	tail  *pageFrame // 哨兵尾节点：tail.prev 为最久未访问（LRU）待淘汰的页

	hits         uint64
	misses       uint64
	evictions    uint64
	dirtyFlushes uint64
}

// NewBufferPool 初始化指定页容量的 4KB LRU 缓冲池（例如 capacity=4096 约占 16MB 固定内存）。
func NewBufferPool(file *os.File, capacity int) (*BufferPool, error) {
	if capacity <= 0 {
		capacity = 4096
	}
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}

	head := &pageFrame{pageID: -1}
	tail := &pageFrame{pageID: -1}
	head.next = tail
	tail.prev = head

	return &BufferPool{
		file:     file,
		fileSize: info.Size(),
		capacity: capacity,
		pages:    make(map[int]*pageFrame, capacity),
		head:     head,
		tail:     tail,
	}, nil
}

// GetRecord 从指定页 pageID 中二分查找 targetID。
// 返回值：(记录内容, 页内槽位下标 slot, 是否找到, 错误)。
func (bp *BufferPool) GetRecord(pageID int, targetID uint32) (Record, int, bool, error) {
	bp.mu.Lock()
	defer bp.mu.Unlock()

	frame, err := bp.fetchPageLocked(pageID)
	if err != nil {
		return Record{}, -1, false, err
	}

	slot, found := binarySearchPage(frame.data[:frame.validBytes], targetID)
	if !found {
		return Record{}, -1, false, nil
	}
	off := slot * RecordSize
	return DecodeRecord(frame.data[off : off+RecordSize]), slot, true, nil
}

// UpdateRecord 原地修改指定页 pageID 槽位 slot 的 16 字节定长记录，并将该页标记为脏页。
// 若 writeThrough 为 true，则立即将更新后的 16 字节写回磁盘并清掉脏标（不刷整页更省 I/O）。
func (bp *BufferPool) UpdateRecord(pageID int, slot int, rec Record, writeThrough bool) error {
	bp.mu.Lock()
	defer bp.mu.Unlock()

	frame, err := bp.fetchPageLocked(pageID)
	if err != nil {
		return err
	}
	off := slot * RecordSize
	if off < 0 || off+RecordSize > frame.validBytes {
		return fmt.Errorf("storage: slot %d out of range in page %d", slot, pageID)
	}

	EncodeRecord(frame.data[off:off+RecordSize], rec)
	frame.dirty = true

	if writeThrough {
		if err := bp.writePageToDisk(frame); err != nil {
			return err
		}
		frame.dirty = false
	}
	return nil
}

// FlushAll 将缓冲池中所有脏页写回磁盘并调用 fsync 确保持久化到存储设备。
func (bp *BufferPool) FlushAll() error {
	bp.mu.Lock()
	defer bp.mu.Unlock()

	for _, frame := range bp.pages {
		if frame.dirty {
			if err := bp.writePageToDisk(frame); err != nil {
				return err
			}
			frame.dirty = false
		}
	}
	return bp.file.Sync()
}

// Stats 返回缓冲池命中率与淘汰统计快照。
func (bp *BufferPool) Stats() BufferStats {
	bp.mu.Lock()
	defer bp.mu.Unlock()
	return BufferStats{
		Capacity:     bp.capacity,
		CachedPages:  len(bp.pages),
		Hits:         bp.hits,
		Misses:       bp.misses,
		Evictions:    bp.evictions,
		DirtyFlushes: bp.dirtyFlushes,
	}
}

// fetchPageLocked 获取 pageID 对应的 4KB 缓存页（调用方已持有 bp.mu 锁）。
func (bp *BufferPool) fetchPageLocked(pageID int) (*pageFrame, error) {
	// 1. 缓存命中：记命中并移到链表头（最近使用 MRU）
	if frame, ok := bp.pages[pageID]; ok {
		bp.hits++
		bp.moveToHead(frame)
		return frame, nil
	}

	// 2. 缓存未命中：先从磁盘读出新页（避免淘汰完旧页后才发现请求的 pageID 非法）
	bp.misses++
	frame, err := bp.readPageFromDisk(pageID)
	if err != nil {
		return nil, err
	}

	// 3. 若缓存已满，先确保队尾最久未用页（LRU）若是脏页已安全刷盘，再摘链并淘汰
	if len(bp.pages) >= bp.capacity {
		victim := bp.tail.prev
		if victim != bp.head {
			if victim.dirty {
				if err := bp.writePageToDisk(victim); err != nil {
					return nil, err
				}
				victim.dirty = false
			}
			bp.removeNode(victim)
			delete(bp.pages, victim.pageID)
			bp.evictions++
		}
	}

	// 4. 将新页挂到链表头并登记到索引 map
	bp.addToHead(frame)
	bp.pages[pageID] = frame
	return frame, nil
}

// ==================== 底层双向链表操作与磁盘页 I/O 辅助函数 ====================

func (bp *BufferPool) addToHead(f *pageFrame) {
	f.prev = bp.head
	f.next = bp.head.next
	bp.head.next.prev = f
	bp.head.next = f
}

func (bp *BufferPool) removeNode(f *pageFrame) {
	f.prev.next = f.next
	f.next.prev = f.prev
	f.prev = nil
	f.next = nil
}

func (bp *BufferPool) moveToHead(f *pageFrame) {
	bp.removeNode(f)
	bp.addToHead(f)
}

func (bp *BufferPool) popTail() *pageFrame {
	victim := bp.tail.prev
	if victim == bp.head {
		return nil
	}
	bp.removeNode(victim)
	return victim
}

func (bp *BufferPool) readPageFromDisk(pageID int) (*pageFrame, error) {
	off := int64(pageID) * PageSize
	if off < 0 || off >= bp.fileSize {
		return nil, fmt.Errorf("storage: page %d out of range", pageID)
	}
	want := int64(PageSize)
	if off+want > bp.fileSize {
		want = bp.fileSize - off
	}

	frame := &pageFrame{
		pageID:     pageID,
		validBytes: int(want),
	}
	n, err := bp.file.ReadAt(frame.data[:want], off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if n != int(want) {
		return nil, fmt.Errorf("storage: short read on page %d: got %d want %d", pageID, n, want)
	}
	return frame, nil
}

func (bp *BufferPool) writePageToDisk(f *pageFrame) error {
	off := int64(f.pageID) * PageSize
	n, err := bp.file.WriteAt(f.data[:f.validBytes], off)
	if err != nil {
		return err
	}
	if n != f.validBytes {
		return fmt.Errorf("storage: short write on page %d: wrote %d want %d", f.pageID, n, f.validBytes)
	}
	bp.dirtyFlushes++
	return nil
}

// binarySearchPage 在单个有序 4KB 页的定长记录中二分查找 targetID（最多仅 8 次比较）。
func binarySearchPage(pageBytes []byte, targetID uint32) (slot int, found bool) {
	count := len(pageBytes) / RecordSize
	lo, hi := 0, count-1
	for lo <= hi {
		mid := lo + (hi-lo)/2
		id := binary.LittleEndian.Uint32(pageBytes[mid*RecordSize : mid*RecordSize+4])
		if id == targetID {
			return mid, true
		}
		if id < targetID {
			lo = mid + 1
		} else {
			hi = mid - 1
		}
	}
	return -1, false
}
