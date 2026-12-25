package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"sync"
	"testing"
)

func TestPackUnpackRoundTrip(t *testing.T) {
	p := NewBinaryPacker(DefaultMaxPayload)

	cases := []struct {
		name  string
		frame *Frame
	}{
		{
			name: "normal json payload",
			frame: &Frame{
				MsgType: MsgInput,
				Flags:   FlagJSON,
				SeqID:   42,
				Payload: []byte(`{"dx":1,"dy":0,"action":"attack"}`),
			},
		},
		{
			name: "empty payload heartbeat ping",
			frame: &Frame{
				Version: CurrentVersion,
				MsgType: MsgPing,
				Flags:   FlagNone,
				SeqID:   10086,
				Payload: nil,
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := p.Pack(tc.frame)
			if err != nil {
				t.Fatalf("Pack failed: %v", err)
			}
			if len(raw) != HeaderSize+len(tc.frame.Payload) {
				t.Fatalf("unexpected raw length: got %d, want %d", len(raw), HeaderSize+len(tc.frame.Payload))
			}

			got, err := p.Unpack(bytes.NewReader(raw))
			if err != nil {
				t.Fatalf("Unpack failed: %v", err)
			}
			if got.Version != CurrentVersion {
				t.Errorf("Version: got %d, want %d", got.Version, CurrentVersion)
			}
			if got.MsgType != tc.frame.MsgType {
				t.Errorf("MsgType: got %d, want %d", got.MsgType, tc.frame.MsgType)
			}
			if got.Flags != tc.frame.Flags {
				t.Errorf("Flags: got %d, want %d", got.Flags, tc.frame.Flags)
			}
			if got.SeqID != tc.frame.SeqID {
				t.Errorf("SeqID: got %d, want %d", got.SeqID, tc.frame.SeqID)
			}
			if !bytes.Equal(got.Payload, tc.frame.Payload) {
				t.Errorf("Payload: got %q, want %q", got.Payload, tc.frame.Payload)
			}
		})
	}
}

// TestUnpackStickyPackets 模拟 TCP 粘包：5 帧连续黏在一个字节流里，必须逐帧准确拆出。
func TestUnpackStickyPackets(t *testing.T) {
	p := NewBinaryPacker(DefaultMaxPayload)
	var stream bytes.Buffer

	want := []*Frame{
		{MsgType: MsgLoginReq, Flags: FlagJSON, SeqID: 1, Payload: []byte(`{"user":"a"}`)},
		{MsgType: MsgPing, Flags: FlagNone, SeqID: 2, Payload: nil},
		{MsgType: MsgInput, Flags: FlagJSON, SeqID: 3, Payload: []byte(`{"x":12.5,"y":8.0}`)},
		{MsgType: MsgDraftPick, Flags: FlagJSON, SeqID: 4, Payload: []byte(`{"choice":2}`)},
		{MsgType: MsgWorldSnapshot, Flags: FlagJSON, SeqID: 5, Payload: bytes.Repeat([]byte("R"), 512)},
	}

	for _, f := range want {
		raw, err := p.Pack(f)
		if err != nil {
			t.Fatalf("Pack seq=%d failed: %v", f.SeqID, err)
		}
		stream.Write(raw)
	}

	r := bytes.NewReader(stream.Bytes())
	for i, w := range want {
		got, err := p.Unpack(r)
		if err != nil {
			t.Fatalf("Unpack frame #%d failed: %v", i, err)
		}
		if got.SeqID != w.SeqID || got.MsgType != w.MsgType || !bytes.Equal(got.Payload, w.Payload) {
			t.Fatalf("frame #%d mismatch: got %+v, want %+v", i, got, w)
		}
	}

	// 全部拆完后再读应当返回 io.EOF
	if _, err := p.Unpack(r); !errors.Is(err, io.EOF) {
		t.Fatalf("expected io.EOF after draining stream, got: %v", err)
	}
}

// chunkedReader 模拟极端 TCP 半包/碎片：每次 Read 最多只吐 maxChunk 字节。
type chunkedReader struct {
	data     []byte
	pos      int
	maxChunk int
}

func (c *chunkedReader) Read(p []byte) (int, error) {
	if c.pos >= len(c.data) {
		return 0, io.EOF
	}
	n := len(p)
	if n > c.maxChunk {
		n = c.maxChunk
	}
	if remain := len(c.data) - c.pos; n > remain {
		n = remain
	}
	copy(p[:n], c.data[c.pos:c.pos+n])
	c.pos += n
	return n, nil
}

// TestUnpackFragmentedPackets 模拟极端 TCP 半包：每次只到达 2 字节，验证完整重组。
func TestUnpackFragmentedPackets(t *testing.T) {
	p := NewBinaryPacker(DefaultMaxPayload)
	want := &Frame{
		MsgType: MsgWorldSnapshot,
		Flags:   FlagJSON,
		SeqID:   999,
		Payload: []byte(`{"tick":120,"players":[{"id":1,"x":10.5,"y":20.5,"z":0,"hp":100}]}`),
	}

	raw, err := p.Pack(want)
	if err != nil {
		t.Fatalf("Pack failed: %v", err)
	}

	r := &chunkedReader{data: raw, maxChunk: 2}
	got, err := p.Unpack(r)
	if err != nil {
		t.Fatalf("Unpack fragmented failed: %v", err)
	}
	if got.SeqID != want.SeqID || !bytes.Equal(got.Payload, want.Payload) {
		t.Fatalf("fragmented mismatch: got %+v, want %+v", got, want)
	}
}

func TestUnpackInvalidMagicAndVersion(t *testing.T) {
	p := NewBinaryPacker(DefaultMaxPayload)
	raw, err := p.Pack(&Frame{MsgType: MsgPing, SeqID: 1})
	if err != nil {
		t.Fatalf("Pack failed: %v", err)
	}

	// 1. 篡改 Magic
	badMagic := append([]byte(nil), raw...)
	badMagic[0] = 0xFF
	if _, err := p.Unpack(bytes.NewReader(badMagic)); !errors.Is(err, ErrInvalidMagic) {
		t.Fatalf("want ErrInvalidMagic, got %v", err)
	}

	// 2. 篡改 Version
	badVer := append([]byte(nil), raw...)
	badVer[2] = 0x99
	if _, err := p.Unpack(bytes.NewReader(badVer)); !errors.Is(err, ErrUnsupportedVersion) {
		t.Fatalf("want ErrUnsupportedVersion, got %v", err)
	}
}

func TestUnpackPayloadTooLarge(t *testing.T) {
	p := NewBinaryPacker(128)

	// Pack 侧拦截超大负载
	if _, err := p.Pack(&Frame{MsgType: MsgInput, Payload: make([]byte, 129)}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("Pack: want ErrPayloadTooLarge, got %v", err)
	}

	// Unpack 侧模拟恶意客户端伪造 1GB 帧头，必须在分配内存前立即拦截
	fakeHdr := make([]byte, HeaderSize)
	binary.BigEndian.PutUint16(fakeHdr[0:2], Magic)
	fakeHdr[2] = CurrentVersion
	fakeHdr[3] = uint8(MsgInput)
	binary.BigEndian.PutUint32(fakeHdr[9:13], 1024*1024*1024) // 1 GB!
	if _, err := p.Unpack(bytes.NewReader(fakeHdr)); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("Unpack: want ErrPayloadTooLarge, got %v", err)
	}
}

func TestUnpackCorruptedChecksum(t *testing.T) {
	p := NewBinaryPacker(DefaultMaxPayload)
	raw, err := p.Pack(&Frame{
		MsgType: MsgInput,
		Flags:   FlagJSON,
		SeqID:   7,
		Payload: []byte(`{"hp":100}`),
	})
	if err != nil {
		t.Fatalf("Pack failed: %v", err)
	}

	// 翻转负载中的 1 个 bit，模拟传输损坏或中间人篡改
	raw[HeaderSize+2] ^= 0x01
	if _, err := p.Unpack(bytes.NewReader(raw)); !errors.Is(err, ErrChecksumMismatch) {
		t.Fatalf("want ErrChecksumMismatch, got %v", err)
	}
}

func TestPackerConcurrentRace(t *testing.T) {
	p := NewBinaryPacker(DefaultMaxPayload)
	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				f := &Frame{
					MsgType: MsgInput,
					Flags:   FlagJSON,
					SeqID:   uint32(id*1000 + i),
					Payload: []byte(`{"move":"right"}`),
				}
				raw, err := p.Pack(f)
				if err != nil {
					t.Errorf("Pack err: %v", err)
					return
				}
				got, err := p.Unpack(bytes.NewReader(raw))
				if err != nil || got.SeqID != f.SeqID {
					t.Errorf("Unpack err=%v got=%+v", err, got)
					return
				}
			}
		}(g)
	}
	wg.Wait()
}
