package protocol

import "errors"

// 15 字节定长二进制帧头定义（Big-Endian 网络字节序）：
//
//  0       2         3         4       5       9            13         15
//  +-------+---------+---------+-------+-------+------------+----------+-----------+
//  | Magic | Version | MsgType | Flags | SeqID | PayloadLen | Checksum |  Payload  |
//  |  2 B  |   1 B   |   1 B   |  1 B  |  4 B  |    4 B     |   2 B    |    N B    |
//  +-------+---------+---------+-------+-------+------------+----------+-----------+
const (
	Magic             uint16 = 0x5241 // ASCII "RA" (RogueArena)
	CurrentVersion    uint8  = 0x01
	HeaderSize               = 15
	DefaultMaxPayload        = 64 * 1024 // 单帧最大负载 64KB，防恶意超大包 OOM
)

// Flags 帧标志位（预留扩展：JSON/Binary/压缩/ACK）
const (
	FlagNone   uint8 = 0x00
	FlagJSON   uint8 = 0x01
	FlagBinary uint8 = 0x02
)

// MsgType 应用层消息类型
type MsgType uint8

const (
	// 系统控制与保活 (0x01 ~ 0x0F)
	MsgPing  MsgType = 0x01
	MsgPong  MsgType = 0x02
	MsgError MsgType = 0x0F

	// 认证、角色档案与局外商店持久化 (0x10 ~ 0x2F) —— 选做 1 & 2
	MsgRegisterReq  MsgType = 0x10
	MsgRegisterResp MsgType = 0x11
	MsgLoginReq     MsgType = 0x12
	MsgLoginResp    MsgType = 0x13
	MsgProfileReq   MsgType = 0x14
	MsgProfileResp  MsgType = 0x15
	MsgShopBuyReq   MsgType = 0x16
	MsgShopBuyResp  MsgType = 0x17
	MsgEquipReq     MsgType = 0x18
	MsgEquipResp    MsgType = 0x19
	MsgUpgradeReq   MsgType = 0x1A
	MsgUpgradeResp  MsgType = 0x1B

	// 大厅与多房间管理 (0x30 ~ 0x4F) —— 选做 3
	MsgRoomListReq   MsgType = 0x30
	MsgRoomListResp  MsgType = 0x31
	MsgCreateRoomReq MsgType = 0x32
	MsgCreateRoomRsp MsgType = 0x33
	MsgJoinRoomReq   MsgType = 0x34
	MsgJoinRoomResp  MsgType = 0x35
	MsgLeaveRoomReq  MsgType = 0x36
	MsgLeaveRoomResp MsgType = 0x37
	MsgAddBotReq     MsgType = 0x38
	MsgAddBotResp    MsgType = 0x39
	MsgStartMatchReq MsgType = 0x3A
	MsgStartMatchRsp MsgType = 0x3B

	// 局内 20Hz 实时肉鸽对战同步 (0x50 ~ 0x6F)
	MsgInput         MsgType = 0x50 // 客户端输入意图：移动/普攻/技能/冲刺/喝药
	MsgWorldSnapshot MsgType = 0x51 // 服务端 20Hz 权威世界状态快照
	MsgDraftOffer    MsgType = 0x52 // 服务端下发肉鸽三选一词条
	MsgDraftPick     MsgType = 0x53 // 客户端选择词条 (0/1/2)
	MsgMatchOver     MsgType = 0x54 // 对局结算与战利品奖励
)

// Frame 表示协议层的一帧完整消息。
type Frame struct {
	Version uint8
	MsgType MsgType
	Flags   uint8
	SeqID   uint32
	Payload []byte
}

// 协议解析错误定义（便于精确单测与网络层断连判定）
var (
	ErrInvalidMagic       = errors.New("protocol: invalid magic header")
	ErrUnsupportedVersion = errors.New("protocol: unsupported protocol version")
	ErrPayloadTooLarge    = errors.New("protocol: payload length exceeds limit")
	ErrChecksumMismatch   = errors.New("protocol: crc16 checksum mismatch")
)
