package server

import (
	"bufio"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"time"

	"ledger-engine/internal/protocol"
	"ledger-engine/internal/scheduler"
)

// LedgerStore 抽象账本存储引擎接口：
// 既可接入实验一的高并发内存分片账本（*account.Store），也可无缝接入实验二的亿级磁盘引擎（*storage.DiskStore）。
type LedgerStore interface {
	GetBalance(id uint32) (int64, error)
	Deposit(id uint32, amount int64) (int64, error)
	Withdraw(id uint32, amount int64) (int64, error)
	TransferWithBalances(fromID, toID uint32, amount int64) (fromBal int64, toBal int64, err error)
	ApplyInterest(id uint32, rateBps int64) (interest int64, newBalance int64, err error)
	SampleIDs(n int) []uint32
	TotalBalance() (count int, total int64)
}

// Server 是面向多用户客户端的原生 TCP 接入网关（业务路由见 handlers.go）。
type Server struct {
	store      LedgerStore
	sched      *scheduler.Scheduler
	batchDelay time.Duration // 演示抢占时的可选单笔延迟（压测时为 0）

	jobsMu   sync.RWMutex
	jobs     map[string]*scheduler.BatchJob
	jobOrder []string // 按提交顺序记录批处理 ID，超出上限自动清理已完成旧记录防内存堆积

	mu       sync.Mutex
	listener net.Listener
	conns    map[net.Conn]struct{} // 追踪所有活跃客户端连接，确保 Close() 时主动断开空闲连接不卡死
	connWG   sync.WaitGroup
}

// New 创建 TCP 服务端实例。
func New(store LedgerStore, sched *scheduler.Scheduler, batchDelay time.Duration) *Server {
	return &Server{
		store:      store,
		sched:      sched,
		batchDelay: batchDelay,
		jobs:       make(map[string]*scheduler.BatchJob),
		conns:      make(map[net.Conn]struct{}),
	}
}

func (s *Server) setListener(ln net.Listener) {
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
}

func (s *Server) trackConn(conn net.Conn, add bool) {
	s.mu.Lock()
	if add {
		s.conns[conn] = struct{}{}
	} else {
		delete(s.conns, conn)
	}
	s.mu.Unlock()
}

// Close 关闭监听端口、主动断开所有在途/空闲客户端连接，并等待所有连接协程安全退出。
func (s *Server) Close() error {
	s.mu.Lock()
	ln := s.listener
	s.listener = nil
	activeConns := make([]net.Conn, 0, len(s.conns))
	for c := range s.conns {
		activeConns = append(activeConns, c)
	}
	s.mu.Unlock()

	var err error
	if ln != nil {
		err = ln.Close()
	}
	for _, c := range activeConns {
		_ = c.Close()
	}
	s.connWG.Wait()
	return err
}

// ListenAndServe 监听指定地址（如 ":9090"）并开始接入客户端连接。
func (s *Server) ListenAndServe(addr string) error {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Serve 在已打开的监听器 ln 上循环接收客户端连接，为每个连接启动一个独立协程处理。
func (s *Server) Serve(ln net.Listener) error {
	s.setListener(ln)
	defer ln.Close()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			continue
		}
		s.trackConn(conn, true)
		s.connWG.Add(1)
		go s.handleConn(conn)
	}
}

// handleConn 负责单个 TCP 客户端连接的按行收发循环（一行一条 JSON 请求/响应）。
func (s *Server) handleConn(conn net.Conn) {
	defer s.connWG.Done()
	defer s.trackConn(conn, false)
	defer conn.Close()

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 256*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var req protocol.Request
		if err := json.Unmarshal(line, &req); err != nil {
			if writeErr := protocol.WriteJSONLine(conn, protocol.Response{
				OK:    false,
				Error: "invalid json: " + err.Error(),
			}); writeErr != nil {
				return
			}
			continue
		}
		resp := s.dispatch(req)
		if err := protocol.WriteJSONLine(conn, resp); err != nil {
			return
		}
	}
}
