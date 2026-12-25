#pragma once

// RogueArenaProtocol.h
// Unreal Engine C++ (FSocket) 客户端对接头文件 —— 与 Go 服务端 15B 二进制协议 100% 位级对齐。
// 帧头布局（Big-Endian 网络字节序）：
//   [0..1]   Magic      uint16 = 0x5241 ("RA")
//   [2]      Version    uint8  = 0x01
//   [3]      MsgType    uint8
//   [4]      Flags      uint8  (0x01 = JSON)
//   [5..8]   SeqID      uint32
//   [9..12]  PayloadLen uint32
//   [13..14] Checksum   uint16 (CRC-16/CCITT-FALSE 覆盖 Header[0..12] + Payload)
//   [15..]   Payload    UTF-8 JSON Bytes

#include "CoreMinimal.h"
#include "Sockets.h"

namespace RogueArena
{
    static constexpr uint16 kMagic = 0x5241;
    static constexpr uint8  kVersion = 0x01;
    static constexpr int32  kHeaderSize = 15;
    static constexpr uint32 kMaxPayloadSize = 64 * 1024;
    static constexpr uint8  kFlagJSON = 0x01;

    enum class EMsgType : uint8
    {
        Ping           = 0x01,
        Pong           = 0x02,
        Error          = 0x0F,

        RegisterReq    = 0x10,
        RegisterResp   = 0x11,
        LoginReq       = 0x12,
        LoginResp      = 0x13,
        ProfileReq     = 0x14,
        ProfileResp    = 0x15,
        ShopBuyReq     = 0x16,
        ShopBuyResp    = 0x17,
        EquipReq       = 0x18,
        EquipResp      = 0x19,
        UpgradeReq     = 0x1A,
        UpgradeResp    = 0x1B,

        RoomListReq    = 0x30,
        RoomListResp   = 0x31,
        CreateRoomReq  = 0x32,
        CreateRoomResp = 0x33,
        JoinRoomReq    = 0x34,
        JoinRoomResp   = 0x35,
        LeaveRoomReq   = 0x36,
        LeaveRoomResp  = 0x37,
        AddBotReq      = 0x38,
        AddBotResp     = 0x39,
        StartMatchReq  = 0x3A,
        StartMatchResp = 0x3B,

        Input          = 0x50,
        WorldSnapshot  = 0x51,
        DraftOffer     = 0x52,
        DraftPick      = 0x53,
        MatchOver      = 0x54,
    };

    struct FProtocolFrame
    {
        uint8    Version = kVersion;
        EMsgType MsgType = EMsgType::Ping;
        uint8    Flags   = kFlagJSON;
        uint32   SeqID   = 0;
        TArray<uint8> Payload;
    };

    inline uint16 ComputeCRC16(const uint8* Header13, const uint8* Payload, int32 PayloadLen)
    {
        uint16 Crc = 0xFFFF;
        auto Update = [&Crc](const uint8* Data, int32 Len)
        {
            for (int32 i = 0; i < Len; ++i)
            {
                Crc ^= static_cast<uint16>(Data[i]) << 8;
                for (int32 b = 0; b < 8; ++b)
                {
                    Crc = (Crc & 0x8000) ? static_cast<uint16>((Crc << 1) ^ 0x1021) : static_cast<uint16>(Crc << 1);
                }
            }
        };
        Update(Header13, 13);
        if (Payload && PayloadLen > 0)
        {
            Update(Payload, PayloadLen);
        }
        return Crc;
    }

    inline TArray<uint8> PackFrame(const FProtocolFrame& Frame)
    {
        const uint32 PayloadLen = static_cast<uint32>(Frame.Payload.Num());
        TArray<uint8> Out;
        Out.SetNumUninitialized(kHeaderSize + PayloadLen);

        Out[0] = static_cast<uint8>((kMagic >> 8) & 0xFF);
        Out[1] = static_cast<uint8>(kMagic & 0xFF);
        Out[2] = Frame.Version;
        Out[3] = static_cast<uint8>(Frame.MsgType);
        Out[4] = Frame.Flags;

        Out[5]  = static_cast<uint8>((Frame.SeqID >> 24) & 0xFF);
        Out[6]  = static_cast<uint8>((Frame.SeqID >> 16) & 0xFF);
        Out[7]  = static_cast<uint8>((Frame.SeqID >> 8) & 0xFF);
        Out[8]  = static_cast<uint8>(Frame.SeqID & 0xFF);

        Out[9]  = static_cast<uint8>((PayloadLen >> 24) & 0xFF);
        Out[10] = static_cast<uint8>((PayloadLen >> 16) & 0xFF);
        Out[11] = static_cast<uint8>((PayloadLen >> 8) & 0xFF);
        Out[12] = static_cast<uint8>(PayloadLen & 0xFF);

        const uint16 Crc = ComputeCRC16(Out.GetData(), Frame.Payload.GetData(), Frame.Payload.Num());
        Out[13] = static_cast<uint8>((Crc >> 8) & 0xFF);
        Out[14] = static_cast<uint8>(Crc & 0xFF);

        if (PayloadLen > 0)
        {
            FMemory::Memcpy(Out.GetData() + kHeaderSize, Frame.Payload.GetData(), PayloadLen);
        }
        return Out;
    }

    // ReadExact 从 UE FSocket 循环读取精确字节数，彻底解决 TCP 半包问题。
    inline bool ReadExact(FSocket* Socket, uint8* Buffer, int32 BytesToRead)
    {
        int32 Offset = 0;
        while (Offset < BytesToRead)
        {
            int32 ReadNow = 0;
            if (!Socket->Recv(Buffer + Offset, BytesToRead - Offset, ReadNow) || ReadNow <= 0)
            {
                return false;
            }
            Offset += ReadNow;
        }
        return true;
    }

    inline bool UnpackFrame(FSocket* Socket, FProtocolFrame& OutFrame)
    {
        uint8 Hdr[kHeaderSize];
        if (!ReadExact(Socket, Hdr, kHeaderSize))
        {
            return false;
        }
        const uint16 Magic = (static_cast<uint16>(Hdr[0]) << 8) | Hdr[1];
        if (Magic != kMagic || Hdr[2] != kVersion)
        {
            return false;
        }

        const uint32 SeqID = (static_cast<uint32>(Hdr[5]) << 24) |
                             (static_cast<uint32>(Hdr[6]) << 16) |
                             (static_cast<uint32>(Hdr[7]) << 8) |
                             static_cast<uint32>(Hdr[8]);

        const uint32 PayloadLen = (static_cast<uint32>(Hdr[9]) << 24) |
                                  (static_cast<uint32>(Hdr[10]) << 16) |
                                  (static_cast<uint32>(Hdr[11]) << 8) |
                                  static_cast<uint32>(Hdr[12]);

        const uint16 ExpectedCrc = (static_cast<uint16>(Hdr[13]) << 8) | Hdr[14];
        if (PayloadLen > kMaxPayloadSize)
        {
            return false;
        }

        OutFrame.Payload.SetNumUninitialized(PayloadLen);
        if (PayloadLen > 0 && !ReadExact(Socket, OutFrame.Payload.GetData(), static_cast<int32>(PayloadLen)))
        {
            return false;
        }

        const uint16 ActualCrc = ComputeCRC16(Hdr, OutFrame.Payload.GetData(), OutFrame.Payload.Num());
        if (ActualCrc != ExpectedCrc)
        {
            return false;
        }

        OutFrame.Version = Hdr[2];
        OutFrame.MsgType = static_cast<EMsgType>(Hdr[3]);
        OutFrame.Flags   = Hdr[4];
        OutFrame.SeqID   = SeqID;
        return true;
    }
}
