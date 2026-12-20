package storage

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"sort"
)

// SparseIndex 保存每个 4KB 磁盘页首条记录的 AccountID。
// 切片内部全为 uint32 值类型、零指针，Go GC 扫描开销为 0；2 亿去重记录（约 70 万页）仅占 ~2.8MB 内存。
type SparseIndex struct {
	pageFirstIDs []uint32
	totalRecords int64
}

// BuildSparseIndex 按 1MB 整块顺序读取已排序定长文件 accounts.dat，构建稀疏内存索引。
func BuildSparseIndex(f *os.File) (*SparseIndex, error) {
	idx, _, _, err := BuildIndexAndMeta(f, false)
	return idx, err
}

// BuildIndexAndMeta 单趟 1MB 整块顺序扫描 accounts.dat，同时构建：
//  1. 零 GC 稀疏内存索引（每 4KB 页首条 AccountID）；
//  2. 可选零 GC 位图布隆过滤器（用于 O(1) 零磁盘 I/O 拦截不存在账户）；
//  3. 全库初始总余额（供 O(1) 实时监控统计，避免 2 亿数据下每次查看状态都全表扫盘）。
func BuildIndexAndMeta(f *os.File, enableBloom bool) (idx *SparseIndex, bloom *BloomFilter, totalBalance int64, err error) {
	info, err := f.Stat()
	if err != nil {
		return nil, nil, 0, err
	}
	size := info.Size()
	if size%RecordSize != 0 {
		return nil, nil, 0, fmt.Errorf("storage: corrupted dat file size %d (not multiple of %d)", size, RecordSize)
	}

	totalRecords := size / RecordSize
	if totalRecords == 0 {
		return &SparseIndex{}, nil, 0, nil
	}

	numPages := int((totalRecords + RecordsPerPage - 1) / RecordsPerPage)
	firstIDs := make([]uint32, numPages)
	if enableBloom {
		bloom = NewBloomFilter(totalRecords, 0.01)
	}

	// 每次顺序读取 256 个 4KB 页（1MB），大幅减少 2 亿数据下的系统调用次数
	const pagesPerChunk = 256
	buf := make([]byte, pagesPerChunk*PageSize)

	var fileOff int64
	pageIdx := 0
	for fileOff < size {
		want := int64(len(buf))
		if fileOff+want > size {
			want = size - fileOff
		}
		n, readErr := f.ReadAt(buf[:want], fileOff)
		if readErr != nil && readErr != io.EOF {
			return nil, nil, 0, fmt.Errorf("storage: sequential scan failed at offset %d: %w", fileOff, readErr)
		}
		if int64(n) != want {
			return nil, nil, 0, fmt.Errorf("storage: short read at offset %d: got %d want %d", fileOff, n, want)
		}

		chunk := buf[:n]
		for off := 0; off < len(chunk); off += PageSize {
			pageEnd := off + PageSize
			if pageEnd > len(chunk) {
				pageEnd = len(chunk)
			}
			pageBytes := chunk[off:pageEnd]
			firstIDs[pageIdx] = binary.LittleEndian.Uint32(pageBytes[0:4])
			pageIdx++

			// 同时累加全库总余额并填充布隆过滤器
			for recOff := 0; recOff < len(pageBytes); recOff += RecordSize {
				if bloom != nil {
					id := binary.LittleEndian.Uint32(pageBytes[recOff : recOff+4])
					bloom.Add(id)
				}
				bal := int64(binary.LittleEndian.Uint64(pageBytes[recOff+4 : recOff+12]))
				totalBalance += bal
			}
		}
		fileOff += int64(n)
	}

	return &SparseIndex{
		pageFirstIDs: firstIDs,
		totalRecords: totalRecords,
	}, bloom, totalBalance, nil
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
