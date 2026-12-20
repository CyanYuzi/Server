package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"sort"
)

// SparseIndex 保存每个 4KB 磁盘页首条记录的 AccountID。
// 切片内部全为 uint32 值类型、零指针，Go GC 扫描开销为 0；2 亿去重记录（约 70 万页）仅占 ~2.8MB 内存。
type SparseIndex struct {
	pageFirstIDs []uint32
	totalRecords int64
}

// BuildSparseIndex 扫描已排序定长文件 accounts.dat，每隔 4KB 读取每页第 1 条记录的 AccountID 构建稀疏索引。
func BuildSparseIndex(f *os.File) (*SparseIndex, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	size := info.Size()
	if size%RecordSize != 0 {
		return nil, fmt.Errorf("storage: corrupted dat file size %d (not multiple of %d)", size, RecordSize)
	}

	totalRecords := size / RecordSize
	if totalRecords == 0 {
		return &SparseIndex{}, nil
	}

	numPages := int((totalRecords + RecordsPerPage - 1) / RecordsPerPage)
	firstIDs := make([]uint32, numPages)

	var idBuf [4]byte
	for p := 0; p < numPages; p++ {
		off := int64(p) * PageSize
		if _, err := f.ReadAt(idBuf[:], off); err != nil {
			return nil, fmt.Errorf("storage: read page %d first id failed: %w", p, err)
		}
		firstIDs[p] = binary.LittleEndian.Uint32(idBuf[:])
	}

	return &SparseIndex{
		pageFirstIDs: firstIDs,
		totalRecords: totalRecords,
	}, nil
}

// NumPages 返回总 4KB 磁盘页数。
func (idx *SparseIndex) NumPages() int {
	return len(idx.pageFirstIDs)
}

// TotalRecords 返回数据文件总账户记录数。
func (idx *SparseIndex) TotalRecords() int64 {
	return idx.totalRecords
}

// MemoryBytes 返回稀疏索引在内存中占用的字节数（用于实验报告统计）。
func (idx *SparseIndex) MemoryBytes() int {
	return len(idx.pageFirstIDs) * 4
}

// LocatePage 根据目标账户 targetID，在严格递增的 pageFirstIDs 中定位它可能所在的 4KB 页号。
// 若索引为空，或 targetID 小于全库最小 ID，直接返回 0, false（零磁盘 I/O 拦截）。
func (idx *SparseIndex) LocatePage(targetID uint32) (int, bool) {
	if len(idx.pageFirstIDs) == 0 || targetID < idx.pageFirstIDs[0] {
		return 0, false
	}
	// 找到第一个严格大于 targetID 的页下标，减 1 即为最后一个 <= targetID 的页号
	pos := sort.Search(len(idx.pageFirstIDs), func(i int) bool {
		return idx.pageFirstIDs[i] > targetID
	})
	return pos - 1, true
}
