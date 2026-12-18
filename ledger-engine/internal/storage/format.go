package storage

import "encoding/binary"

const (
	// RecordSize 单条定长账户记录占 16 字节（与 4KB 磁盘页严丝合缝对齐：4096 / 16 = 256 条/页）。
	RecordSize = 16
	// PageSize 磁盘页大小（4KB），对应操作系统默认页大小。
	PageSize = 4096
	// RecordsPerPage 每个 4KB 磁盘页恰好存放 256 条定长账户记录。
	RecordsPerPage = PageSize / RecordSize
)

// Record 表示定长二进制数据文件（accounts.dat）中的一条账户记录。
// 磁盘布局（小端序 LittleEndian，共 16 字节）：
//
//	[0:4]   AccountID    (uint32)
//	[4:12]  BalanceCents (int64，单位：分)
//	[12:16] Flags        (uint32，预留状态位/页对齐填充)
type Record struct {
	AccountID    uint32
	BalanceCents int64
	Flags        uint32
}

// EncodeRecord 将 Record 按小端序写入 buf[0:16]。
func EncodeRecord(buf []byte, r Record) {
	binary.LittleEndian.PutUint32(buf[0:4], r.AccountID)
	binary.LittleEndian.PutUint64(buf[4:12], uint64(r.BalanceCents))
	binary.LittleEndian.PutUint32(buf[12:16], r.Flags)
}

// DecodeRecord 从 buf[0:16] 按小端序解码还原为 Record。
func DecodeRecord(buf []byte) Record {
	id := binary.LittleEndian.Uint32(buf[0:4])
	balanceCents := int64(binary.LittleEndian.Uint64(buf[4:12]))
	flags := binary.LittleEndian.Uint32(buf[12:16])
	return Record{AccountID: id, BalanceCents: balanceCents, Flags: flags}
}
