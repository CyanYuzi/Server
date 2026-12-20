package main

import (
	"bufio"
	_ "embed"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"ledger-engine/internal/config"
	"ledger-engine/internal/protocol"
)

//go:embed index.html
var indexHTML []byte

// uiBridge 作为纯客户端展示层：通过原生 TCP Socket 与 cmd/server 通信，不直接接触任何账本存储或调度器代码。
type uiBridge struct {
	tcpAddr   string
	watermark config.Watermark
}

type actionInput struct {
	Op         string `json:"op"`
	AccountID  uint32 `json:"account_id"`
	FromID     uint32 `json:"from_id"`
	ToID       uint32 `json:"to_id"`
	AmountYuan string `json:"amount_yuan"`
	Count      int    `json:"count"`
	VaryByID   bool   `json:"vary_by_id"`
	RatePct    string `json:"rate_pct"` // 如 "2.50" 表示 2.50% -> 250 bps
	TaskID     string `json:"task_id"`
}

type apiEnvelope struct {
	protocol.Response
	LatencyUS int64  `json:"latency_us"`
	TCPAddr   string `json:"tcp_addr,omitempty"`
	Watermark string `json:"watermark,omitempty"`
}

func main() {
	httpAddr := flag.String("http", ":8080", "Web 控制台本地监听地址")
	tcpAddr := flag.String("tcp", "127.0.0.1:9090", "后端原生 TCP 账务服务端地址")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")
	bridge := &uiBridge{
		tcpAddr:   *tcpAddr,
		watermark: wm,
	}

	fmt.Println("=======================================================")
	fmt.Println("   LedgerEngine WebUI - 图形化监控与业务控制台 (纯TCP前端)")
	fmt.Println("  ", wm.BannerLine())
	fmt.Printf("   浏览器访问: http://127.0.0.1%s  -->  TCP服务端: %s\n", *httpAddr, *tcpAddr)
	fmt.Println("=======================================================")

	srv := &http.Server{
		Addr:              *httpAddr,
		Handler:           bridge.routes(),
		ReadHeaderTimeout: 5 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("webui exited: %v", err)
	}
}

func (b *uiBridge) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", b.handleIndex)
	mux.HandleFunc("/api/meta", b.handleMeta)
	mux.HandleFunc("/api/action", b.handleAction)
	mux.HandleFunc("/api/dashboard", b.handleDashboard)
	return mux
}

func (b *uiBridge) handleIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write(indexHTML)
}

func (b *uiBridge) handleMeta(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"tcp_addr":     b.tcpAddr,
		"watermark":    b.watermark.BannerLine(),
		"student_id":   b.watermark.StudentID,
		"student_name": b.watermark.StudentName,
	})
}

func (b *uiBridge) handleDashboard(w http.ResponseWriter, r *http.Request) {
	t0 := time.Now()
	statsResp, err := b.tcpCall(protocol.Request{Op: "stats"})
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"connected": false,
			"error":     err.Error(),
		})
		return
	}
	logsResp, err := b.tcpCall(protocol.Request{Op: "logs"})
	if err != nil {
		writeJSON(w, http.StatusOK, map[string]any{
			"connected": false,
			"error":     err.Error(),
		})
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"connected":     true,
		"latency_us":    time.Since(t0).Microseconds(),
		"account_count": statsResp.AccountCount,
		"total_balance": statsResp.TotalBalance,
		"stats":         statsResp.Stats,
		"recent_jobs":   statsResp.RecentJobs,
		"logs":          logsResp.Logs,
	})
}

func (b *uiBridge) handleAction(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, apiEnvelope{
			Response: protocol.Response{OK: false, Error: "method not allowed"},
		})
		return
	}

	var in actionInput
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, apiEnvelope{
			Response: protocol.Response{OK: false, Error: "请求参数格式错误: " + err.Error()},
		})
		return
	}

	req := protocol.Request{Op: in.Op}
	switch in.Op {
	case "balance":
		req.AccountID = in.AccountID
	case "deposit", "withdraw":
		cents, err := protocol.ParseYuanToCents(in.AmountYuan)
		if err != nil {
			writeJSON(w, http.StatusOK, apiEnvelope{Response: protocol.Response{OK: false, Error: err.Error()}})
			return
		}
		req.AccountID = in.AccountID
		req.Amount = cents
	case "transfer":
		cents, err := protocol.ParseYuanToCents(in.AmountYuan)
		if err != nil {
			writeJSON(w, http.StatusOK, apiEnvelope{Response: protocol.Response{OK: false, Error: err.Error()}})
			return
		}
		req.FromID = in.FromID
		req.ToID = in.ToID
		req.Amount = cents
	case "batch_payroll":
		cents, err := protocol.ParseYuanToCents(in.AmountYuan)
		if err != nil {
			writeJSON(w, http.StatusOK, apiEnvelope{Response: protocol.Response{OK: false, Error: err.Error()}})
			return
		}
		req.Count = in.Count
		req.Amount = cents
		req.VaryByID = in.VaryByID
	case "batch_interest":
		bps, err := parsePercentToBps(in.RatePct)
		if err != nil {
			writeJSON(w, http.StatusOK, apiEnvelope{Response: protocol.Response{OK: false, Error: err.Error()}})
			return
		}
		req.Count = in.Count
		req.RateBps = bps
	case "batch_progress":
		req.TaskID = in.TaskID
	default:
		writeJSON(w, http.StatusOK, apiEnvelope{Response: protocol.Response{OK: false, Error: "不支持的操作: " + in.Op}})
		return
	}

	t0 := time.Now()
	resp, err := b.tcpCall(req)
	latUS := time.Since(t0).Microseconds()
	if err != nil {
		writeJSON(w, http.StatusOK, apiEnvelope{
			Response:  protocol.Response{OK: false, Error: "TCP 通信失败（请确认 cmd/server 已启动）: " + err.Error()},
			LatencyUS: latUS,
		})
		return
	}

	writeJSON(w, http.StatusOK, apiEnvelope{
		Response:  resp,
		LatencyUS: latUS,
	})
}

func (b *uiBridge) tcpCall(req protocol.Request) (protocol.Response, error) {
	conn, err := net.DialTimeout("tcp", b.tcpAddr, 2*time.Second)
	if err != nil {
		return protocol.Response{}, err
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(5 * time.Second))

	if err := protocol.WriteJSONLine(conn, req); err != nil {
		return protocol.Response{}, err
	}

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)
	if !scanner.Scan() {
		if err := scanner.Err(); err != nil {
			return protocol.Response{}, err
		}
		return protocol.Response{}, fmt.Errorf("server closed connection")
	}

	var resp protocol.Response
	if err := json.Unmarshal(scanner.Bytes(), &resp); err != nil {
		return protocol.Response{}, err
	}
	return resp, nil
}

// parsePercentToBps 将百分数字符串（如 "2.5" 或 "2.50"）精确转为万分比基点（250），避免浮点误差。
func parsePercentToBps(raw string) (int64, error) {
	s := strings.TrimSpace(strings.TrimSuffix(raw, "%"))
	if s == "" || strings.HasPrefix(s, "-") {
		return 0, fmt.Errorf("利率必须为正数")
	}
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return 0, fmt.Errorf("利率格式错误")
	}
	whole, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || whole < 0 {
		return 0, fmt.Errorf("利率格式错误")
	}
	var frac int64
	if len(parts) == 2 {
		f := parts[1]
		if len(f) == 0 || len(f) > 2 {
			return 0, fmt.Errorf("利率最多保留两位小数（如 2.50）")
		}
		if len(f) == 1 {
			f += "0"
		}
		frac, err = strconv.ParseInt(f, 10, 64)
		if err != nil || frac < 0 {
			return 0, fmt.Errorf("利率小数部分错误")
		}
	}
	bps := whole*100 + frac
	if bps <= 0 {
		return 0, fmt.Errorf("利率必须大于 0")
	}
	return bps, nil
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
