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

const (
	defaultMaxConns        = 1024
	defaultIdleReadTimeout = 5 * time.Minute
	defaultWriteTimeout    = 10 * time.Second
)

// Server 是面向多用户客户端的原生 TCP 接入网关（业务路由见 handlers.go）。
type Server struct {
	store      LedgerStore
	sched      *scheduler.Scheduler
	batchDelay time.Duration // 演示抢占时的可选单笔延迟（压测时为 0）

	maxConns        int
	idleReadTimeout time.Duration
	writeTimeout    time.Duration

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
		store:           store,
		sched:           sched,
		batchDelay:      batchDelay,
		maxConns:        defaultMaxConns,
		idleReadTimeout: defaultIdleReadTimeout,
		writeTimeout:    defaultWriteTimeout,
		jobs:            make(map[string]*scheduler.BatchJob),
		conns:           make(map[net.Conn]struct{}),
	}
}

// SetLimits 调整公网防护参数：最大并发连接数、空闲读超时和写超时（<=0 则保留原值）。
func (s *Server) SetLimits(maxConns int, idleReadTimeout, writeTimeout time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if maxConns > 0 {
		s.maxConns = maxConns
	}
	if idleReadTimeout > 0 {
		s.idleReadTimeout = idleReadTimeout
	}
	if writeTimeout > 0 {
		s.writeTimeout = writeTimeout
	}
}

func (s *Server) setListener(ln net.Listener) {
	s.mu.Lock()
	s.listener = ln
	s.mu.Unlock()
}

func (s *Server) tryTrackConn(conn net.Conn) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.maxConns > 0 && len(s.conns) >= s.maxConns {
		return false
	}
	s.conns[conn] = struct{}{}
	return true
}

func (s *Server) untrackConn(conn net.Conn) {
	s.mu.Lock()
	delete(s.conns, conn)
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
		if !s.tryTrackConn(conn) {
			_ = conn.SetWriteDeadline(time.Now().Add(2 * time.Second))
			_ = protocol.WriteJSONLine(conn, protocol.Response{
				OK:    false,
				Error: "server: max connections reached",
			})
			_ = conn.Close()
			continue
		}
		s.connWG.Add(1)
		go s.handleConn(conn)
	}
}

// handleConn 负责单个 TCP 客户端连接的按行收发循环（带空闲读超时与写超时防护）。
func (s *Server) handleConn(conn net.Conn) {
	defer s.connWG.Done()
	defer s.untrackConn(conn)
	defer conn.Close()

	s.mu.Lock()
	idleTimeout := s.idleReadTimeout
	writeTimeout := s.writeTimeout
	s.mu.Unlock()

	scanner := bufio.NewScanner(conn)
	scanner.Buffer(make([]byte, 64*1024), 256*1024)
	for {
		if idleTimeout > 0 {
			_ = conn.SetReadDeadline(time.Now().Add(idleTimeout))
		}
		if !scanner.Scan() {
			return
		}
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var req protocol.Request
		if err := json.Unmarshal(line, &req); err != nil {
			if writeTimeout > 0 {
				_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
			}
			if writeErr := protocol.WriteJSONLine(conn, protocol.Response{
				OK:    false,
				Error: "invalid json: " + err.Error(),
			}); writeErr != nil {
				return
			}
			continue
		}
		resp := s.dispatch(req)
		if writeTimeout > 0 {
			_ = conn.SetWriteDeadline(time.Now().Add(writeTimeout))
		}
		if err := protocol.WriteJSONLine(conn, resp); err != nil {
			return
		}
	}
}
