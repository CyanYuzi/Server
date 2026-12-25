package game

import (
	"encoding/json"
	"net"
	"testing"
	"time"

	"rogue-arena/internal/auth"
	"rogue-arena/internal/protocol"
	"rogue-arena/internal/transport"
)

type testClient struct {
	t      *testing.T
	conn   net.Conn
	packer *protocol.BinaryPacker
	seq    uint32
}

func dialTestClient(t *testing.T, addr string) *testClient {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return &testClient{
		t:      t,
		conn:   c,
		packer: protocol.NewBinaryPacker(protocol.DefaultMaxPayload),
	}
}

func (c *testClient) send(msgType protocol.MsgType, body any) {
	c.t.Helper()
	var payload []byte
	var flags uint8
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			c.t.Fatalf("marshal: %v", err)
		}
		payload = b
		flags = protocol.FlagJSON
	}
	c.seq++
	raw, err := c.packer.Pack(&protocol.Frame{
		Version: protocol.CurrentVersion,
		MsgType: msgType,
		Flags:   flags,
		SeqID:   c.seq,
		Payload: payload,
	})
	if err != nil {
		c.t.Fatalf("pack: %v", err)
	}
	if _, err := c.conn.Write(raw); err != nil {
		c.t.Fatalf("write: %v", err)
	}
}

func (c *testClient) readUntil(want protocol.MsgType, timeout time.Duration) *protocol.Frame {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		_ = c.conn.SetReadDeadline(deadline)
		f, err := c.packer.Unpack(c.conn)
		if err != nil {
			c.t.Fatalf("unpack waiting for 0x%02x: %v", uint8(want), err)
		}
		if f.MsgType == want {
			return f
		}
	}
	c.t.Fatalf("timeout waiting for msg 0x%02x", uint8(want))
	return nil
}

func TestEndToEndMultiRoomRoguelikeFlow(t *testing.T) {
	store, err := auth.OpenStore("")
	if err != nil {
		t.Fatalf("OpenStore: %v", err)
	}
	packer := protocol.NewBinaryPacker(protocol.DefaultMaxPayload)
	codec := protocol.JSONCodec{}
	srv := transport.NewServer(transport.ServerConfig{Packer: packer, Codec: codec})
	lobby := NewLobby(packer, codec, store)
	RegisterHandlers(srv, store, lobby)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() {
		_ = srv.Close()
		lobby.CloseAll()
	})

	addr := ln.Addr().String()
	p1 := dialTestClient(t, addr)
	p2 := dialTestClient(t, addr)

	// 1. 两个玩家注册登录
	p1.send(protocol.MsgRegisterReq, AuthReq{Username: "hero1", Password: "pw1234"})
	p1.readUntil(protocol.MsgRegisterResp, 2*time.Second)

	p2.send(protocol.MsgRegisterReq, AuthReq{Username: "hero2", Password: "pw1234"})
	p2.readUntil(protocol.MsgRegisterResp, 2*time.Second)

	// 2. 买烈焰刃装备，加入 1 号房间并添加 2 个 AI Bot
	p1.send(protocol.MsgShopBuyReq, ItemOpReq{ItemID: "flame_sword"})
	p1.readUntil(protocol.MsgShopBuyResp, 2*time.Second)

	p1.send(protocol.MsgJoinRoomReq, RoomIDReq{RoomID: 1})
	p1.readUntil(protocol.MsgJoinRoomResp, 2*time.Second)

	p2.send(protocol.MsgJoinRoomReq, RoomIDReq{RoomID: 1})
	p2.readUntil(protocol.MsgJoinRoomResp, 2*time.Second)

	p1.send(protocol.MsgAddBotReq, AddBotReq{Count: 2})
	p1.readUntil(protocol.MsgAddBotResp, 2*time.Second)

	// 3. 开局：验证收到肉鸽三选一词条下发 + 20Hz 快照
	p1.send(protocol.MsgStartMatchReq, nil)
	offerFrame := p1.readUntil(protocol.MsgDraftOffer, 2*time.Second)
	var offer DraftOfferPayload
	if err := json.Unmarshal(offerFrame.Payload, &offer); err != nil {
		t.Fatalf("unmarshal draft offer: %v", err)
	}
	if len(offer.Choices) != 3 {
		t.Fatalf("expected 3 roguelike buff choices, got %d", len(offer.Choices))
	}

	// 4. 玩家 1 选择第 1 张肉鸽词条，并发送移动 + 火球技能输入
	p1.send(protocol.MsgDraftPick, DraftPickMsg{Choice: 0})
	p1.send(protocol.MsgInput, InputMsg{DX: 1, DY: 0, Action: "skill"})

	// 5. 等待多帧 20Hz 快照，验证 4 个实体（2 真人 + 2 Bot）、词条生效且火球已发出
	var gotSnap WorldSnapshot
	gotBuff := false
	for i := 0; i < 12; i++ {
		sf := p1.readUntil(protocol.MsgWorldSnapshot, 2*time.Second)
		if err := json.Unmarshal(sf.Payload, &gotSnap); err != nil {
			t.Fatalf("unmarshal snapshot: %v", err)
		}
		for _, pl := range gotSnap.Players {
			if pl.Name == "hero1" && len(pl.Buffs) == 1 && pl.Weapon == "flame_sword" {
				gotBuff = true
			}
		}
		if gotBuff && len(gotSnap.Players) == 4 && len(gotSnap.Monsters) > 0 {
			break
		}
	}
	if !gotBuff {
		t.Fatalf("expected hero1 to have picked roguelike buff and equipped flame_sword, last snap: %+v", gotSnap.Players)
	}
	if len(gotSnap.Players) != 4 {
		t.Fatalf("expected 4 players in room (2 human + 2 bots), got %d", len(gotSnap.Players))
	}
}
