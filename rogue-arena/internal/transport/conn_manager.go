package transport

import "sync"

// ConnManager 管理所有在线 TCP 会话，支持并发查询、防同账号顶号与停机全量关闭。
type ConnManager struct {
	mu           sync.RWMutex
	sessions     map[uint64]*Session
	userSessions map[uint64]*Session
}

func NewConnManager() *ConnManager {
	return &ConnManager{
		sessions:     make(map[uint64]*Session),
		userSessions: make(map[uint64]*Session),
	}
}

func (m *ConnManager) Add(s *Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.sessions[s.ID()] = s
}

func (m *ConnManager) Remove(s *Session) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.sessions, s.ID())
	if uid := s.UserID(); uid != 0 {
		if cur, ok := m.userSessions[uid]; ok && cur == s {
			delete(m.userSessions, uid)
		}
	}
}

// BindUser 将登录后的 userID 与当前会话绑定；若该账号已在别处在线，返回被顶掉的旧会话并交由调用方或内部关闭。
func (m *ConnManager) BindUser(userID uint64, s *Session) (kicked *Session) {
	m.mu.Lock()
	prev := m.userSessions[userID]
	if prev != nil && prev != s {
		kicked = prev
	}
	s.SetUserID(userID)
	m.userSessions[userID] = s
	m.mu.Unlock()

	if kicked != nil {
		kicked.Close()
	}
	return kicked
}

func (m *ConnManager) GetByUser(userID uint64) (*Session, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	s, ok := m.userSessions[userID]
	return s, ok
}

func (m *ConnManager) Count() int {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return len(m.sessions)
}

func (m *ConnManager) CloseAll() {
	m.mu.RLock()
	list := make([]*Session, 0, len(m.sessions))
	for _, s := range m.sessions {
		list = append(list, s)
	}
	m.mu.RUnlock()

	for _, s := range list {
		s.Close()
	}
}
