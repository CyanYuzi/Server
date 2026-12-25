package transport

import (
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"rogue-arena/internal/protocol"
)

// ServerConfig 网络服务层配置项。
type ServerConfig struct {
	Addr          string
	MaxConns      int
	SendQueueSize int
	ReadTimeout   time.Duration // 心跳/空闲读超时，超时自动踢出僵尸连接
	WriteTimeout  time.Duration // 单次写超时，防慢连接无限挂起
	Packer        protocol.Packer
	Codec         protocol.Codec
}

// Server 封装 TCP 监听、限流接入、双协程会话生命周期管理与优雅停机。
type Server struct {
	cfg    ServerConfig
	Router *Router
	Conns  *ConnManager

	hookMu       sync.RWMutex
	onDisconnect func(s *Session) // 供上层业务注册断线清理（如自动离开游戏房间）

	nextSessID atomic.Uint64
	lnMu       sync.Mutex
	ln         net.Listener
	closed     atomic.Bool
	wg         sync.WaitGroup
}

// SetOnDisconnect 并发安全地注册连接断开回调。
func (s *Server) SetOnDisconnect(fn func(sess *Session)) {
	s.hookMu.Lock()
	s.onDisconnect = fn
	s.hookMu.Unlock()
}

func NewServer(cfg ServerConfig) *Server {
	if cfg.MaxConns <= 0 {
		cfg.MaxConns = 2048
	}
	if cfg.SendQueueSize <= 0 {
		cfg.SendQueueSize = 64
	}
	if cfg.ReadTimeout <= 0 {
		cfg.ReadTimeout = 30 * time.Second
	}
	if cfg.WriteTimeout <= 0 {
		cfg.WriteTimeout = 5 * time.Second
	}
	if cfg.Packer == nil {
		cfg.Packer = protocol.NewBinaryPacker(protocol.DefaultMaxPayload)
	}
	if cfg.Codec == nil {
		cfg.Codec = protocol.JSONCodec{}
	}

	s := &Server{
		cfg:    cfg,
		Router: NewRouter(),
		Conns:  NewConnManager(),
	}

	// 内置系统心跳：收到 MsgPing 立刻原样回带 SeqID 返回 MsgPong，客户端据此测算真实 RTT。
	s.Router.Handle(protocol.MsgPing, func(ctx *Context) {
		_ = ctx.Reply(protocol.MsgPong, nil)
	})
	return s
}

func (s *Server) ListenAndServe() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

func (s *Server) Serve(ln net.Listener) error {
	s.lnMu.Lock()
	s.ln = ln
	s.lnMu.Unlock()

	for {
		conn, err := ln.Accept()
		if err != nil {
			if s.closed.Load() || errors.Is(err, net.ErrClosed) {
				return nil
			}
			continue
		}

		// 连接数过载保护
		if s.Conns.Count() >= s.cfg.MaxConns {
			_ = conn.Close()
			continue
		}

		// 游戏实时交互关闭 Nagle 算法，降低小包合并带来的延迟抖动
		if tc, ok := conn.(*net.TCPConn); ok {
			_ = tc.SetNoDelay(true)
		}

		sess := newSession(
			s.nextSessID.Add(1),
			conn,
			s.cfg.Packer,
			s.cfg.Codec,
			s.cfg.SendQueueSize,
			s.cfg.ReadTimeout,
			s.cfg.WriteTimeout,
		)
		s.Conns.Add(sess)

		s.wg.Add(1)
		go s.runSession(sess)
	}
}

func (s *Server) runSession(sess *Session) {
	defer s.wg.Done()
	defer func() {
		sess.Close()
		s.Conns.Remove(sess)
		s.hookMu.RLock()
		cb := s.onDisconnect
		s.hookMu.RUnlock()
		if cb != nil {
			cb(sess)
		}
	}()

	var ioWG sync.WaitGroup
	ioWG.Add(1)
	go func() {
		defer ioWG.Done()
		sess.writeLoop()
	}()

	sess.readLoop(s.Router)
	ioWG.Wait()
}

// Close 优雅停机：停止 Accept、关闭全部活跃会话并等待读写协程安全退出。
func (s *Server) Close() error {
	s.closed.Store(true)
	s.lnMu.Lock()
	ln := s.ln
	s.lnMu.Unlock()
	if ln != nil {
		_ = ln.Close()
	}
	s.Conns.CloseAll()
	s.wg.Wait()
	return nil
}
