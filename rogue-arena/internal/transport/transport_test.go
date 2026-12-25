package transport

import (
	"encoding/json"
	"net"
	"sync"
	"testing"
	"time"

	"rogue-arena/internal/protocol"
)

func startTestServer(t *testing.T, cfg ServerConfig) (*Server, string) {
	t.Helper()
	srv := NewServer(cfg)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	go func() {
		_ = srv.Serve(ln)
	}()
	t.Cleanup(func() {
		_ = srv.Close()
	})
	return srv, ln.Addr().String()
}

func dialAndSend(t *testing.T, addr string, f *protocol.Frame) (net.Conn, *protocol.Frame) {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	packer := protocol.NewBinaryPacker(protocol.DefaultMaxPayload)
	raw, err := packer.Pack(f)
	if err != nil {
		t.Fatalf("pack: %v", err)
	}
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write: %v", err)
	}
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	resp, err := packer.Unpack(conn)
	if err != nil {
		t.Fatalf("unpack resp: %v", err)
	}
	return conn, resp
}

func TestServerPingPongAndRoundTrip(t *testing.T) {
	srv, addr := startTestServer(t, ServerConfig{})

	type echoReq struct {
		Text string `json:"text"`
	}
	srv.Router.Handle(protocol.MsgInput, func(ctx *Context) {
		var req echoReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgWorldSnapshot, echoReq{Text: "ack:" + req.Text})
	})

	// 1. 测试内置心跳 Ping -> Pong 且原样保留 SeqID
	conn, pong := dialAndSend(t, addr, &protocol.Frame{
		MsgType: protocol.MsgPing,
		SeqID:   77,
	})
	defer conn.Close()
	if pong.MsgType != protocol.MsgPong || pong.SeqID != 77 {
		t.Fatalf("unexpected pong: %+v", pong)
	}

	// 2. 在同一长连接上测试 JSON 业务收发
	packer := protocol.NewBinaryPacker(protocol.DefaultMaxPayload)
	raw, _ := packer.Pack(&protocol.Frame{
		MsgType: protocol.MsgInput,
		Flags:   protocol.FlagJSON,
		SeqID:   88,
		Payload: []byte(`{"text":"slash"}`),
	})
	if _, err := conn.Write(raw); err != nil {
		t.Fatalf("write input: %v", err)
	}
	resp, err := packer.Unpack(conn)
	if err != nil {
		t.Fatalf("unpack input resp: %v", err)
	}
	var got echoReq
	if err := json.Unmarshal(resp.Payload, &got); err != nil {
		t.Fatalf("unmarshal: %v", err)
	}
	if resp.MsgType != protocol.MsgWorldSnapshot || resp.SeqID != 88 || got.Text != "ack:slash" {
		t.Fatalf("unexpected resp: frame=%+v got=%+v", resp, got)
	}
}

func TestRouterMiddlewareOrderAndAuthBlock(t *testing.T) {
	srv, addr := startTestServer(t, ServerConfig{})

	var mu sync.Mutex
	var trace []string
	record := func(s string) {
		mu.Lock()
		trace = append(trace, s)
		mu.Unlock()
	}

	srv.Router.Use(func(next HandlerFunc) HandlerFunc {
		return func(ctx *Context) {
			record("global-before")
			next(ctx)
			record("global-after")
		}
	})

	requireAuth := func(next HandlerFunc) HandlerFunc {
		return func(ctx *Context) {
			record("auth-check")
			if ctx.Session.UserID() == 0 {
				_ = ctx.ReplyError(401, "unauthorized")
				return
			}
			next(ctx)
		}
	}

	srv.Router.Handle(protocol.MsgCreateRoomReq, func(ctx *Context) {
		record("handler")
		_ = ctx.Reply(protocol.MsgCreateRoomRsp, map[string]string{"ok": "yes"})
	}, requireAuth)

	conn, resp := dialAndSend(t, addr, &protocol.Frame{
		MsgType: protocol.MsgCreateRoomReq,
		SeqID:   9,
	})
	defer conn.Close()

	if resp.MsgType != protocol.MsgError {
		t.Fatalf("expected MsgError 401 for unauthenticated user, got %+v", resp)
	}
	mu.Lock()
	defer mu.Unlock()
	want := []string{"global-before", "auth-check", "global-after"}
	if len(trace) != len(want) {
		t.Fatalf("middleware trace mismatch: got %v, want %v", trace, want)
	}
	for i := range want {
		if trace[i] != want[i] {
			t.Fatalf("trace[%d]: got %s, want %s", i, trace[i], want[i])
		}
	}
}

// TestSlowClientBackpressureNoBlock 验证慢客户端缓冲满时 TrySend 绝不阻塞调用方。
func TestSlowClientBackpressureNoBlock(t *testing.T) {
	c1, c2 := net.Pipe()
	defer c1.Close()
	defer c2.Close()

	// 注意：特意不启动 writeLoop 也不从 c2 读，模拟极端卡死的慢客户端
	sess := newSession(
		1,
		c1,
		protocol.NewBinaryPacker(protocol.DefaultMaxPayload),
		protocol.JSONCodec{},
		4, // 极小发送队列，第 5 帧必须触发背压丢包
		time.Second,
		time.Second,
	)

	start := time.Now()
	okCount := 0
	for i := 0; i < 10; i++ {
		if sess.TrySend([]byte("frame")) {
			okCount++
		}
	}
	elapsed := time.Since(start)

	if elapsed > 50*time.Millisecond {
		t.Fatalf("TrySend blocked too long: %v", elapsed)
	}
	if okCount != 4 {
		t.Fatalf("expected 4 queued frames, got %d", okCount)
	}
	if sess.DroppedCount() != 6 {
		t.Fatalf("expected 6 dropped frames, got %d", sess.DroppedCount())
	}

	sess.Close()
	if sess.TrySend([]byte("after-close")) {
		t.Fatalf("TrySend must return false after Close()")
	}
}

func TestHeartbeatReadTimeoutDisconnect(t *testing.T) {
	disconnected := make(chan uint64, 1)
	srv, addr := startTestServer(t, ServerConfig{
		ReadTimeout: 80 * time.Millisecond,
	})
	srv.SetOnDisconnect(func(s *Session) {
		disconnected <- s.ID()
	})

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	defer conn.Close()

	select {
	case <-disconnected:
		// 预期：客户端一直不发心跳，服务端 80ms 后自动断开并触发 OnDisconnect
	case <-time.After(1 * time.Second):
		t.Fatalf("expected idle client to be disconnected on heartbeat timeout")
	}
}

func TestConnManagerKickDuplicateUser(t *testing.T) {
	srv, addr := startTestServer(t, ServerConfig{})

	srv.Router.Handle(protocol.MsgLoginReq, func(ctx *Context) {
		srv.Conns.BindUser(42, ctx.Session)
		_ = ctx.Reply(protocol.MsgLoginResp, map[string]bool{"ok": true})
	})

	connA, respA := dialAndSend(t, addr, &protocol.Frame{MsgType: protocol.MsgLoginReq, SeqID: 1})
	defer connA.Close()
	if respA.MsgType != protocol.MsgLoginResp {
		t.Fatalf("login A failed: %+v", respA)
	}

	// 同账号 42 在连接 B 再次登录，应当自动踢掉旧连接 A
	connB, respB := dialAndSend(t, addr, &protocol.Frame{MsgType: protocol.MsgLoginReq, SeqID: 2})
	defer connB.Close()
	if respB.MsgType != protocol.MsgLoginResp {
		t.Fatalf("login B failed: %+v", respB)
	}

	_ = connA.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 1)
	if _, err := connA.Read(buf); err == nil {
		t.Fatalf("expected old connection A to be closed after duplicate login")
	}
}

func TestServerGracefulShutdownWithIdleClients(t *testing.T) {
	srv, addr := startTestServer(t, ServerConfig{ReadTimeout: 10 * time.Second})
	conns := make([]net.Conn, 5)
	for i := range conns {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatalf("dial #%d: %v", i, err)
		}
		conns[i] = c
		defer c.Close()
	}

	// 等待 5 个连接全部登记完成
	deadline := time.Now().Add(500 * time.Millisecond)
	for srv.Conns.Count() < 5 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if srv.Conns.Count() != 5 {
		t.Fatalf("expected 5 active conns, got %d", srv.Conns.Count())
	}

	done := make(chan struct{})
	go func() {
		_ = srv.Close()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(1 * time.Second):
		t.Fatalf("Server.Close() hung with idle clients")
	}
	if srv.Conns.Count() != 0 {
		t.Fatalf("expected 0 active conns after Close, got %d", srv.Conns.Count())
	}
}
