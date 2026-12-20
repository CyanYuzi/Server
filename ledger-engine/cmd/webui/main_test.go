package main

import (
	"bytes"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"ledger-engine/internal/account"
	"ledger-engine/internal/config"
	"ledger-engine/internal/scheduler"
	"ledger-engine/internal/server"
)

// TestWebUIBridgeEndToEnd 端到端验证：HTTP 前端请求 -> cmd/webui TCP 桥接 -> 原生 TCP cmd/server -> Scheduler + AccountStore。
func TestWebUIBridgeEndToEnd(t *testing.T) {
	store := account.NewStore()
	_, _ = store.CreateAccount(1179572757, 1_250_000)
	_, _ = store.CreateAccount(2045514596, 2_345_600)
	for i := uint32(1); i <= 20; i++ {
		_, _ = store.CreateAccount(i, 100_000)
	}

	sched := scheduler.New(scheduler.DefaultConfig())
	defer sched.Shutdown()
	tcpSrv := server.New(store, sched, 0)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("tcp listen failed: %v", err)
	}
	go func() { _ = tcpSrv.Serve(ln) }()
	defer tcpSrv.Close()

	bridge := &uiBridge{
		tcpAddr:   ln.Addr().String(),
		watermark: config.Watermark{StudentID: "TEST01", StudentName: "Tester"},
	}
	handler := bridge.routes()

	// 1. 静态首页渲染
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK || !bytes.Contains(rec.Body.Bytes(), []byte("LedgerEngine")) {
		t.Fatalf("GET / failed: code=%d", rec.Code)
	}

	// 2. 通过前端接口发起实时转账（底层走真实 TCP）
	body := `{"op":"transfer","from_id":1179572757,"to_id":2045514596,"amount_yuan":"100.50"}`
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/api/action", bytes.NewBufferString(body)))
	var txResp apiEnvelope
	if err := json.Unmarshal(rec.Body.Bytes(), &txResp); err != nil {
		t.Fatalf("unmarshal transfer resp failed: %v", err)
	}
	if !txResp.OK || txResp.FromBalance != 1_239_950 || txResp.ToBalance != 2_355_650 {
		t.Fatalf("unexpected transfer resp: %+v", txResp)
	}

	// 3. 查询监控大盘接口 /api/dashboard
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/dashboard", nil))
	var dash map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &dash); err != nil {
		t.Fatalf("unmarshal dashboard failed: %v", err)
	}
	if connected, _ := dash["connected"].(bool); !connected {
		t.Fatalf("expected connected=true, got %+v", dash)
	}
}
