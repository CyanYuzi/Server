package protocol

import "encoding/json"

// Codec 负责把业务结构体与字节负载互相转换（借鉴 easytcp 的可插拔 Codec 接口）。
// 默认使用 JSONCodec 方便与 UE C++ FJsonSerializer 快速联调；后续可无痛替换二进制或 Protobuf。
type Codec interface {
	Marshal(v any) ([]byte, error)
	Unmarshal(data []byte, v any) error
	Flag() uint8
}

// JSONCodec 基于 Go 标准库 encoding/json 的默认负载编解码器。
type JSONCodec struct{}

func (JSONCodec) Marshal(v any) ([]byte, error)      { return json.Marshal(v) }
func (JSONCodec) Unmarshal(data []byte, v any) error { return json.Unmarshal(data, v) }
func (JSONCodec) Flag() uint8                        { return FlagJSON }
