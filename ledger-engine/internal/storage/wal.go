package storage

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
)

const (
	walMagic      uint32 = 0x57414C31 // "WAL1"
	walRecordSize        = 44

	WALOpSingle   uint32 = 1 // 单账户余额更新（存款/取款/计息）
	WALOpTransfer uint32 = 2 // 跨账户原子转账
)

// WALEntry 表示一条已提交的幂等预写日志记录（存修改后的“新余额 After-Image”）。
// 存新余额而不是增减差值的好处：崩溃恢复时即使重复重放多次（幂等性），最终余额依然完全一致。
//
// 磁盘布局（固定 44 字节，小端序）：
//
//	[0:4]   Magic       (0x57414C31)
//	[4:8]   OpType      (1=Single, 2=Transfer)
//	[8:16]  LSN         (单调递增日志序列号)
//	[16:20] FromID      (uint32)
//	[20:28] NewFromBal  (int64，单位：分)
//	[28:32] ToID        (uint32，单账户操作为 0)
//	[32:40] NewToBal    (int64，单账户操作为 0)
//	[40:44] CRC32       (对前 40 字节的 IEEE 校验码，用于识别断电写半截的残缺记录)
type WALEntry struct {
	OpType     uint32
	LSN        uint64
	FromID     uint32
	NewFromBal int64
	ToID       uint32
	NewToBal   int64
}

// WAL 实现带 CRC32 完整性校验与 fsync 刷盘的预写日志。
type WAL struct {
	mu      sync.Mutex
	path    string
	file    *os.File
	nextLSN uint64
	syncIO  bool
}

// OpenWAL 打开或创建 WAL 日志文件。
func OpenWAL(path string, syncIO bool) (*WAL, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return nil, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	return &WAL{
		path:   path,
		file:   f,
		syncIO: syncIO,
	}, nil
}

// Append 将一条事务日志编码追加到文件末尾，并在 syncIO 为 true 时调用 fsync 强制落盘。
func (w *WAL) Append(entry WALEntry) (uint64, error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.nextLSN++
	entry.LSN = w.nextLSN

	var buf [walRecordSize]byte
	encodeWALEntry(buf[:], entry)

	if _, err := w.file.Seek(0, io.SeekEnd); err != nil {
		return 0, err
	}
	if _, err := w.file.Write(buf[:]); err != nil {
		return 0, err
	}
	if w.syncIO {
		if err := w.file.Sync(); err != nil {
			return 0, err
		}
	}
	return entry.LSN, nil
}

// Replay 从头扫描 WAL 文件，返回所有通过 Magic 和 CRC32 校验的完整日志记录。
// 若文件尾部存在因断电/强杀导致的半截写入或校验失败记录，自动安全截断丢弃残缺尾部。
func (w *WAL) Replay() (entries []WALEntry, truncatedBytes int64, err error) {
	w.mu.Lock()
	defer w.mu.Unlock()

	info, err := w.file.Stat()
	if err != nil {
		return nil, 0, err
	}
	fileSize := info.Size()
	if fileSize == 0 {
		return nil, 0, nil
	}

	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}

	var buf [walRecordSize]byte
	var validOffset int64
	var maxLSN uint64

	for validOffset < fileSize {
		n, readErr := io.ReadFull(w.file, buf[:])
		if readErr != nil {
			if errors.Is(readErr, io.EOF) {
				break
			}
			if errors.Is(readErr, io.ErrUnexpectedEOF) {
				// 尾部不足 44 字节的残缺写入：截断丢弃，视为该笔未提交事务回滚
				truncatedBytes = fileSize - validOffset
				break
			}
			return nil, 0, fmt.Errorf("wal: read failed at offset %d (n=%d): %w", validOffset, n, readErr)
		}

		entry, ok := decodeWALEntry(buf[:])
		if !ok {
			// Magic 或 CRC32 校验不通过：截断该处及之后损坏内容
			truncatedBytes = fileSize - validOffset
			break
		}

		entries = append(entries, entry)
		if entry.LSN > maxLSN {
			maxLSN = entry.LSN
		}
		validOffset += walRecordSize
	}

	if truncatedBytes > 0 {
		if err := w.file.Truncate(validOffset); err != nil {
			return nil, 0, fmt.Errorf("wal: truncate corrupted tail failed: %w", err)
		}
		if w.syncIO {
			_ = w.file.Sync()
		}
	}

	w.nextLSN = maxLSN
	_, _ = w.file.Seek(0, io.SeekEnd)
	return entries, truncatedBytes, nil
}

// Reset 在所有脏页已安全 FlushAll() + fsync 到数据文件后清空 WAL（Checkpoint）。
func (w *WAL) Reset() error {
	w.mu.Lock()
	defer w.mu.Unlock()

	if err := w.file.Truncate(0); err != nil {
		return err
	}
	if _, err := w.file.Seek(0, io.SeekStart); err != nil {
		return err
	}
	if w.syncIO {
		return w.file.Sync()
	}
	return nil
}

// Close 关闭 WAL 文件句柄。
func (w *WAL) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.file == nil {
		return nil
	}
	err := w.file.Close()
	w.file = nil
	return err
}

func encodeWALEntry(buf []byte, e WALEntry) {
	binary.LittleEndian.PutUint32(buf[0:4], walMagic)
	binary.LittleEndian.PutUint32(buf[4:8], e.OpType)
	binary.LittleEndian.PutUint64(buf[8:16], e.LSN)
	binary.LittleEndian.PutUint32(buf[16:20], e.FromID)
	binary.LittleEndian.PutUint64(buf[20:28], uint64(e.NewFromBal))
	binary.LittleEndian.PutUint32(buf[28:32], e.ToID)
	binary.LittleEndian.PutUint64(buf[32:40], uint64(e.NewToBal))
	sum := crc32.ChecksumIEEE(buf[0:40])
	binary.LittleEndian.PutUint32(buf[40:44], sum)
}

func decodeWALEntry(buf []byte) (WALEntry, bool) {
	if len(buf) < walRecordSize {
		return WALEntry{}, false
	}
	if binary.LittleEndian.Uint32(buf[0:4]) != walMagic {
		return WALEntry{}, false
	}
	wantCRC := binary.LittleEndian.Uint32(buf[40:44])
	if crc32.ChecksumIEEE(buf[0:40]) != wantCRC {
		return WALEntry{}, false
	}
	return WALEntry{
		OpType:     binary.LittleEndian.Uint32(buf[4:8]),
		LSN:        binary.LittleEndian.Uint64(buf[8:16]),
		FromID:     binary.LittleEndian.Uint32(buf[16:20]),
		NewFromBal: int64(binary.LittleEndian.Uint64(buf[20:28])),
		ToID:       binary.LittleEndian.Uint32(buf[28:32]),
		NewToBal:   int64(binary.LittleEndian.Uint64(buf[32:40])),
	}, true
}
