package protocol

import (
	"encoding/binary"
	"errors"
	"io"
	"sync"
)

// Packer 负责在 TCP 字节流上完成「封包」与「拆包」（解决粘包与半包问题）。
type Packer interface {
	Pack(f *Frame) ([]byte, error)
	Unpack(r io.Reader) (*Frame, error)
}

// BinaryPacker 实现 15 字节定长帧头 + 变长体的二进制封包/拆包器。
type BinaryPacker struct {
	MaxPayloadSize int
	headerPool     sync.Pool // 复用 15 字节帧头缓冲，减少高并发拆包时的堆分配
}

// NewBinaryPacker 创建默认二进制封包器（单帧上限 64KB）。
func NewBinaryPacker(maxPayload int) *BinaryPacker {
	if maxPayload <= 0 {
		maxPayload = DefaultMaxPayload
	}
	return &BinaryPacker{
		MaxPayloadSize: maxPayload,
		headerPool: sync.Pool{
			New: func() any {
				buf := make([]byte, HeaderSize)
				return &buf
			},
		},
	}
}

// Pack 将 Frame 编码为二进制字节切片（Big-Endian 网络字节序）：
//
//	[0:2]   Magic       uint16 (0x5241)
//	[2]     Version     uint8  (若 f.Version == 0 默认填 CurrentVersion)
//	[3]     MsgType     uint8
//	[4]     Flags       uint8
//	[5:9]   SeqID       uint32
//	[9:13]  PayloadLen  uint32
//	[13:15] Checksum    uint16 = ChecksumCRC16(buf[:13], f.Payload)
//	[15:]   Payload     []byte
func (p *BinaryPacker) Pack(f *Frame) ([]byte, error) {
	// TODO(你来写):
	// 1. 校验 f 不能为 nil，且 len(f.Payload) <= p.MaxPayloadSize（超过返回 ErrPayloadTooLarge）
	if f == nil {
		return nil, errors.New("protocol: nil frame")
	}
	if len(f.Payload) > p.MaxPayloadSize {
		return nil, ErrPayloadTooLarge
	}
	// 2. 确定 version（若 f.Version == 0 则使用 CurrentVersion）
	version := f.Version
	if f.Version == 0 {
		version = CurrentVersion
	}
	// 3. 分配总长度 HeaderSize + len(f.Payload) 的 buf
	buf := make([]byte, HeaderSize+len(f.Payload))
	// 4. 用 binary.BigEndian 依次写入 Magic、Version、MsgType、Flags、SeqID、PayloadLen
	binary.BigEndian.PutUint16(buf[0:2], Magic)
	buf[2] = version
	buf[3] = uint8(f.MsgType)
	buf[4] = f.Flags
	binary.BigEndian.PutUint32(buf[5:9], f.SeqID)
	binary.BigEndian.PutUint32(buf[9:13], uint32(len(f.Payload)))
	// 5. 计算 ChecksumCRC16(buf[:13], f.Payload) 写入 buf[13:15]
	crc := ChecksumCRC16(buf[:13], f.Payload)
	binary.BigEndian.PutUint16(buf[13:15], crc)
	// 6. 将 f.Payload 拷贝到 buf[HeaderSize:] 并返回 buf
	copy(buf[HeaderSize:], f.Payload)
	return buf, nil
}

// Unpack 从 io.Reader 中精确读取并校验一帧完整消息（天然免疫 TCP 粘包与半包）。
func (p *BinaryPacker) Unpack(r io.Reader) (*Frame, error) {
	// TODO(你来写):
	// 1. 从 p.headerPool 取出 15 字节帧头缓冲（别忘了用 defer 放回 headerPool！）
	bufPtr := p.headerPool.Get().(*[]byte)
	defer p.headerPool.Put(bufPtr)
	hdr := *bufPtr
	// 2. 用 io.ReadFull(r, hdr) 读满 15 字节帧头；若出错直接返回 err（注意保留 io.EOF）
	if _, err := io.ReadFull(r, hdr); err != nil {
		return nil, err
	}
	// 3. 解析并校验 Magic（!= Magic 返回 ErrInvalidMagic）与 Version（!= CurrentVersion 返回 ErrUnsupportedVersion）
	magic := binary.BigEndian.Uint16(hdr[0:2])
	if magic != Magic {
		return nil, ErrInvalidMagic
	}
	version := hdr[2]
	if version != CurrentVersion {
		return nil, ErrUnsupportedVersion
	}
	// 4. 解析 MsgType、Flags、SeqID、PayloadLen、expectedCRC
	msgType := MsgType(hdr[3])
	flags := hdr[4]
	seqID := binary.BigEndian.Uint32(hdr[5:9])
	payloadLen := binary.BigEndian.Uint32(hdr[9:13])
	expectedCRC := binary.BigEndian.Uint16(hdr[13:15])
	// 5. 必须在 make payload 之前先检查 payloadLen > p.MaxPayloadSize（超过直接返回 ErrPayloadTooLarge，防恶意大包 OOM）
	if int(payloadLen) > p.MaxPayloadSize {
		return nil, ErrPayloadTooLarge
	}
	// 6. 若 payloadLen > 0，分配 payload 并用 io.ReadFull(r, payload) 读满
	var payload []byte
	if payloadLen > 0 {
		payload = make([]byte, int(payloadLen))
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
	}
	// 7. 计算 actualCRC := ChecksumCRC16(hdr[:13], payload)，若 != expectedCRC 返回 ErrChecksumMismatch
	actualCRC := ChecksumCRC16(hdr[:13], payload)
	if actualCRC != expectedCRC {
		return nil, ErrChecksumMismatch
	}
	return &Frame{
		Version: version,
		MsgType: msgType,
		Flags:   flags,
		SeqID:   seqID,
		Payload: payload,
	}, nil
}
