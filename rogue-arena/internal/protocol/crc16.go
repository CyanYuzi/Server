package protocol

// CRC-16/CCITT-FALSE（poly=0x1021, init=0xFFFF, 无反转, 无异或）
// 工业通信与游戏协议最常用标准，UE C++ 侧仅需约 10 行即可实现完全一致的查表校验。
var crc16Table = func() [256]uint16 {
	var table [256]uint16
	for i := 0; i < 256; i++ {
		crc := uint16(i) << 8
		for bit := 0; bit < 8; bit++ {
			if crc&0x8000 != 0 {
				crc = (crc << 1) ^ 0x1021
			} else {
				crc <<= 1
			}
		}
		table[i] = crc
	}
	return table
}()

// ChecksumCRC16 计算一段或多个字节切片串联后的 CRC-16/CCITT-FALSE 校验值。
// 我们的协议规定：Checksum 覆盖 [Header 前 13 字节 (Magic..PayloadLen)] + [Payload 全部字节]。
func ChecksumCRC16(parts ...[]byte) uint16 {
	crc := uint16(0xFFFF)
	for _, data := range parts {
		for _, b := range data {
			crc = (crc << 8) ^ crc16Table[byte(crc>>8)^b]
		}
	}
	return crc
}
