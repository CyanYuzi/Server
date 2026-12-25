package transport

import (
	"bufio"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"rogue-arena/internal/protocol"
)

// Session 表示一条活跃的客户端 TCP 会话，采用「读协程 + 写协程」双协程分离模型。
type Session struct {
	id           uint64
	conn         net.Conn
	br           *bufio.Reader // 8KB 读缓冲，避免 Unpack 每次触发多次 read() 系统调用
	packer       protocol.Packer
	codec        protocol.Codec
	sendCh       chan []byte // 有界出站缓冲队列，配合 TrySend 实现慢客户端非阻塞背压
	closed       chan struct{}
	closeOnce    sync.Once
	readTimeout  time.Duration
	writeTimeout time.Duration

	dropped  atomic.Uint64 // 因客户端消费过慢被丢弃的出站帧计数
	userID   atomic.Uint64
	roomID   atomic.Uint64
	attrMu   sync.RWMutex
	username string
}

func newSession(
	id uint64,
	conn net.Conn,
	packer protocol.Packer,
	codec protocol.Codec,
	sendQueueSize int,
	readTimeout, writeTimeout time.Duration,
) *Session {
	if sendQueueSize <= 0 {
		sendQueueSize = 64
	}
	return &Session{
		id:           id,
		conn:         conn,
		br:           bufio.NewReaderSize(conn, 8*1024),
		packer:       packer,
		codec:        codec,
		sendCh:       make(chan []byte, sendQueueSize),
		closed:       make(chan struct{}),
		readTimeout:  readTimeout,
		writeTimeout: writeTimeout,
	}
}

func (s *Session) ID() uint64              { return s.id }
func (s *Session) RemoteAddr() string      { return s.conn.RemoteAddr().String() }
func (s *Session) DroppedCount() uint64    { return s.dropped.Load() }
func (s *Session) UserID() uint64          { return s.userID.Load() }
func (s *Session) SetUserID(uid uint64)    { s.userID.Store(uid) }
func (s *Session) RoomID() uint64          { return s.roomID.Load() }
func (s *Session) SetRoomID(rid uint64)    { s.roomID.Store(rid) }
func (s *Session) Closed() <-chan struct{} { return s.closed }

func (s *Session) Username() string {
	s.attrMu.RLock()
	defer s.attrMu.RUnlock()
	return s.username
}

func (s *Session) SetUsername(name string) {
	s.attrMu.Lock()
	defer s.attrMu.Unlock()
	s.username = name
}

// Close 幂等关闭会话与底层 TCP 连接，唤醒阻塞中的读/写协程。
func (s *Session) Close() {
	s.closeOnce.Do(func() {
		close(s.closed)
		_ = s.conn.Close()
	})
}

// SendFrame 将 Frame 封包后非阻塞投递到出站缓冲队列。
func (s *Session) SendFrame(f *protocol.Frame) bool {
	raw, err := s.packer.Pack(f)
	if err != nil {
		return false
	}
	return s.TrySend(raw)
}

// TrySend 非阻塞发送已编码好的二进制帧切片（房间 20Hz 广播时多人共享同一份只读 raw 切片）。
//
// 核心架构意义：绝不能阻塞调用方（尤其是 20Hz 房间主循环）！
func (s *Session) TrySend(raw []byte) bool {
	select {
	case <-s.closed:
		return false
	default:
	}

	select {
	case <-s.closed:
		return false
	case s.sendCh <- raw:
		return true
	default:
		s.dropped.Add(1)
		return false
	}
}

// writeLoop 独立写协程：持续从 s.sendCh 取出二进制帧并写入底层 TCP 连接。
func (s *Session) writeLoop() {
	defer s.Close()
	for {
		select {
		case <-s.closed:
			return
		case raw := <-s.sendCh:
			if s.writeTimeout > 0 {
				if err := s.conn.SetWriteDeadline(time.Now().Add(s.writeTimeout)); err != nil {
					return
				}
			}
			if _, err := s.conn.Write(raw); err != nil {
				return
			}
		}
	}
}

// readLoop 独立读协程：不断从带缓冲的 s.br 中拆出完整 Frame 并交由 Router 分发。
func (s *Session) readLoop(router *Router) {
	defer s.Close()
	for {
		select {
		case <-s.closed:
			return
		default:
		}
		if s.readTimeout > 0 {
			if err := s.conn.SetReadDeadline(time.Now().Add(s.readTimeout)); err != nil {
				return
			}
		}
		frame, err := s.packer.Unpack(s.br)
		if err != nil {
			return
		}
		router.Dispatch(&Context{
			Session: s,
			Frame:   frame,
			Codec:   s.codec,
		})
	}
}
