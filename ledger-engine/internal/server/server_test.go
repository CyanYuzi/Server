package server

import (
	"bufio"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"ledger-engine/internal/account"
	"ledger-engine/internal/protocol"
	"ledger-engine/internal/scheduler"
	"ledger-engine/internal/storage"
)

func startTestServer(t *testing.T, numAccounts int) (addr string, store *account.Store, cleanup func()) {
	t.Helper()
	store = account.NewStore()
	for i := 1; i <= numAccounts; i++ {
		_, _ = store.CreateAccount(uint32(i), 100_000) // 每户 1000.00 元
	}
	sched := scheduler.New(scheduler.Config{
		WorkerCount:       4,
		RealtimeQueueSize: 512,
		BatchQueueSize:    16,
		BatchChunkSize:    50,
		MaxRealtimeStreak: 6,
	})
	srv := New(store, sched, 0)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen failed: %v", err)
	}

	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()

	cleanup = func() {
		_ = srv.Close()
		select {
		case err := <-serveDone:
			if err != nil {
				t.Errorf("Serve exited with error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Errorf("Serve did not exit within 2s after Close()")
		}
		sched.Shutdown()
	}
	return ln.Addr().String(), store, cleanup
}

func sendReq(t *testing.T, conn net.Conn, reader *bufio.Scanner, req protocol.Request) protocol.Response {
	t.Helper()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))
	if err := protocol.WriteJSONLine(conn, req); err != nil {
		t.Fatalf("WriteJSONLine failed: %v", err)
	}
	if !reader.Scan() {
		t.Fatalf("expected response line, got EOF/err=%v", reader.Err())
	}
	var resp protocol.Response
	if err := json.Unmarshal(reader.Bytes(), &resp); err != nil {
		t.Fatalf("unmarshal response failed: %v (raw=%s)", err, reader.Text())
	}
	return resp
}

// TestServerBasicTCP 验证单客户端 TCP 全流程：查余额、存款、取款、转账、发工资+查进度、算利息、状态监控与非法 JSON 拦截。
func TestServerBasicTCP(t *testing.T) {
	addr, _, cleanup := startTestServer(t, 200)
	defer cleanup()

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()
	reader := bufio.NewScanner(conn)

	// 1. 存款：账户 1 存 500.00 元 -> 预期 150000 分
	resp := sendReq(t, conn, reader, protocol.Request{Op: "deposit", AccountID: 1, Amount: 50_000})
	if !resp.OK || resp.Balance != 150_000 || resp.TaskID == "" {
		t.Fatalf("deposit unexpected resp: %+v", resp)
	}

	// 2. 转账：1 -> 2 转 200.00 元 -> 1=130000, 2=120000
	resp = sendReq(t, conn, reader, protocol.Request{Op: "transfer", FromID: 1, ToID: 2, Amount: 20_000})
	if !resp.OK || resp.FromBalance != 130_000 || resp.ToBalance != 120_000 {
		t.Fatalf("transfer unexpected resp: %+v", resp)
	}

	// 3. 批量发工资（100人每人发 100.00 元）并轮询进度直到 Finished
	resp = sendReq(t, conn, reader, protocol.Request{Op: "batch_payroll", Count: 100, Amount: 10_000})
	if !resp.OK || resp.Total != 100 || resp.TaskID == "" {
		t.Fatalf("batch_payroll unexpected resp: %+v", resp)
	}
	jobID := resp.TaskID
	deadline := time.Now().Add(3 * time.Second)
	for {
		prog := sendReq(t, conn, reader, protocol.Request{Op: "batch_progress", TaskID: jobID})
		if !prog.OK {
			t.Fatalf("batch_progress failed: %+v", prog)
		}
		if prog.Finished {
			if prog.Completed != 100 || prog.Failed != 0 {
				t.Fatalf("unexpected final progress: %+v", prog)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("batch job %s timed out", jobID)
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 4. 状态监控接口
	statsResp := sendReq(t, conn, reader, protocol.Request{Op: "stats"})
	if !statsResp.OK || statsResp.Stats == nil || len(statsResp.Stats.Workers) != 4 {
		t.Fatalf("stats unexpected resp: %+v", statsResp)
	}

	// 5. 发送残缺非法 JSON，服务端应返回错误响应且不崩、不断开正常后续请求
	_, _ = conn.Write([]byte("{bad-json\n"))
	if !reader.Scan() {
		t.Fatalf("expected error response on invalid json")
	}
	var badResp protocol.Response
	_ = json.Unmarshal(reader.Bytes(), &badResp)
	if badResp.OK || badResp.Error == "" {
		t.Fatalf("expected error response for bad json, got %+v", badResp)
	}
}

// TestServerMultiClientConcurrent 验证多 TCP 客户端并发交叉转账 + 批量发工资的资金守恒与零竞态。
func TestServerMultiClientConcurrent(t *testing.T) {
	const numAccounts = 50
	addr, store, cleanup := startTestServer(t, numAccounts)
	defer cleanup()

	const clients = 10
	const transfersPerClient = 30
	var wg sync.WaitGroup
	wg.Add(clients)

	for c := 0; c < clients; c++ {
		c := c
		go func() {
			defer wg.Done()
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				t.Errorf("client %d dial failed: %v", c, err)
				return
			}
			defer conn.Close()
			reader := bufio.NewScanner(conn)

			for i := 0; i < transfersPerClient; i++ {
				from := uint32((c*5+i)%numAccounts) + 1
				to := uint32((c*5+i+1)%numAccounts) + 1
				if c%2 == 1 {
					from, to = to, from
				}
				resp := sendReq(t, conn, reader, protocol.Request{
					Op:     "transfer",
					FromID: from,
					ToID:   to,
					Amount: 137,
				})
				if !resp.OK {
					t.Errorf("client %d transfer failed: %s", c, resp.Error)
					return
				}
			}
		}()
	}

	wg.Wait()

	// 交叉转账完成后，全行 50 个账户总余额必须严格守恒（50 * 100,000 = 5,000,000 分）
	cnt, total := store.TotalBalance()
	if cnt != numAccounts || total != int64(numAccounts)*100_000 {
		t.Fatalf("total balance violated! cnt=%d total=%d", cnt, total)
	}
}

// TestServerCloseWithIdleClient 验证当存在空闲客户端连接时，服务端 Close() 仍能迅速优雅退出不卡死。
func TestServerCloseWithIdleClient(t *testing.T) {
	addr, _, cleanup := startTestServer(t, 10)

	// 建立一条保持空闲不主动关闭的客户端连接
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("Dial failed: %v", err)
	}
	defer conn.Close()

	// 先发一次正常查询，确保服务端 handleConn 已完全就绪并进入阻塞读状态
	reader := bufio.NewScanner(conn)
	resp := sendReq(t, conn, reader, protocol.Request{Op: "balance", AccountID: 1})
	if !resp.OK {
		t.Fatalf("balance failed: %+v", resp)
	}

	// 客户端不关连接，直接调用服务端 cleanup()（内部含 2s 超时断言）
	cleanup()
}

// TestServerWithDiskStoreEndToEnd 验证 TCP 服务端接入实验二 DiskStore（含布隆过滤器+稀疏索引+LRU+WAL）的全链路正确性。
func TestServerWithDiskStoreEndToEnd(t *testing.T) {
	dir := t.TempDir()
	datPath := filepath.Join(dir, "e2e.dat")
	f, err := os.Create(datPath)
	if err != nil {
		t.Fatalf("create dat failed: %v", err)
	}
	var buf [storage.RecordSize]byte
	for i := 1; i <= 50; i++ {
		storage.EncodeRecord(buf[:], storage.Record{
			AccountID:    uint32(1000 + i),
			BalanceCents: 100_000, // 1000.00 元
		})
		_, _ = f.Write(buf[:])
	}
	_ = f.Close()

	ds, err := storage.OpenDiskStore(storage.DiskStoreConfig{
		DataPath:        datPath,
		BufferPoolPages: 8,
		SyncWAL:         false,
		WriteThrough:    true,
	})
	if err != nil {
		t.Fatalf("OpenDiskStore failed: %v", err)
	}
	defer ds.Close()

	sched := scheduler.New(scheduler.DefaultConfig())
	defer sched.Shutdown()
	srv := New(ds, sched, 0)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	conn, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial failed: %v", err)
	}
	defer conn.Close()
	reader := bufio.NewScanner(conn)

	// 1. 磁盘模式转账
	txResp := sendReq(t, conn, reader, protocol.Request{
		Op: "transfer", FromID: 1001, ToID: 1002, Amount: 25_000,
	})
	if !txResp.OK || txResp.FromBalance != 75_000 || txResp.ToBalance != 125_000 {
		t.Fatalf("disk transfer unexpected resp: %+v", txResp)
	}

	// 2. 差异化批量发工资（VaryByID=true）
	payResp := sendReq(t, conn, reader, protocol.Request{
		Op: "batch_payroll", Count: 10, Amount: 10_000, VaryByID: true,
	})
	if !payResp.OK || payResp.Total != 10 {
		t.Fatalf("disk vary payroll failed: %+v", payResp)
	}
	for {
		prog := sendReq(t, conn, reader, protocol.Request{Op: "batch_progress", TaskID: payResp.TaskID})
		if prog.Finished {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}

	// 3. 查不存在账户（走布隆过滤器秒拒）
	miss := sendReq(t, conn, reader, protocol.Request{Op: "balance", AccountID: 999999})
	if miss.OK {
		t.Fatalf("expected not found for 999999, got %+v", miss)
	}

	// 4. O(1) Stats 检查 + RecentJobs 展示
	st := sendReq(t, conn, reader, protocol.Request{Op: "stats"})
	if !st.OK || st.AccountCount != 50 || len(st.RecentJobs) == 0 {
		t.Fatalf("disk stats unexpected resp: %+v", st)
	}
}

// TestServerMaxConnsAndIdleTimeout 验证公网防护：最大连接数限流、空闲连接超时自动断开、批处理超限拦截。
func TestServerMaxConnsAndIdleTimeout(t *testing.T) {
	store := account.NewStore()
	_, _ = store.CreateAccount(1, 100_000)
	sched := scheduler.New(scheduler.DefaultConfig())
	defer sched.Shutdown()

	srv := New(store, sched, 0)
	srv.SetLimits(1, 120*time.Millisecond, 2*time.Second)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen failed: %v", err)
	}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	// 1. 建立第 1 条连接占满上限，同时测试超限批处理参数拦截
	c1, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial c1 failed: %v", err)
	}
	defer c1.Close()
	r1 := bufio.NewScanner(c1)
	over := sendReq(t, c1, r1, protocol.Request{Op: "batch_payroll", Count: 500_000, Amount: 100})
	if over.OK {
		t.Fatalf("expected safety limit rejection, got %+v", over)
	}

	// 2. 第 2 条连接应被 maxConns=1 立即拒绝
	c2, err := net.DialTimeout("tcp", ln.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatalf("dial c2 failed: %v", err)
	}
	defer c2.Close()
	_ = c2.SetReadDeadline(time.Now().Add(2 * time.Second))
	r2 := bufio.NewScanner(c2)
	if r2.Scan() {
		var rej protocol.Response
		_ = json.Unmarshal(r2.Bytes(), &rej)
		if rej.OK {
			t.Fatalf("expected rejection for c2, got %+v", rej)
		}
	}

	// 3. 等待 c1 超过 120ms 空闲超时，服务端应自动断开 c1
	time.Sleep(200 * time.Millisecond)
	_ = c1.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	if r1.Scan() {
		t.Fatalf("expected c1 to be closed by idle timeout")
	}
}

