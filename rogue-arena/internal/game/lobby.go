package game

import (
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"rogue-arena/internal/auth"
	"rogue-arena/internal/protocol"
	"rogue-arena/internal/transport"
)

// Lobby 使用 RWMutex 并发管理多房间生命周期（创建、列表、路由与安全关闭）。
type Lobby struct {
	mu        sync.RWMutex
	rooms     map[uint64]*Room
	nextID    atomic.Uint64
	packer    protocol.Packer
	codec     protocol.Codec
	authStore *auth.Store
}

func NewLobby(packer protocol.Packer, codec protocol.Codec, store *auth.Store) *Lobby {
	l := &Lobby{
		rooms:     make(map[uint64]*Room),
		packer:    packer,
		codec:     codec,
		authStore: store,
	}
	// 默认预置 2 个公共大厅房间，打开客户端即可直接加入
	l.CreateRoom("新手肉鸽竞技场 #1", 8)
	l.CreateRoom("高阶修罗试炼场 #2", 8)
	return l
}

func (l *Lobby) CreateRoom(name string, maxPlayers int) *Room {
	id := l.nextID.Add(1)
	name = strings.TrimSpace(name)
	if name == "" {
		name = fmt.Sprintf("肉鸽竞技场 #%d", id)
	}
	if maxPlayers < 2 || maxPlayers > 32 {
		maxPlayers = 8
	}
	room := NewRoom(id, name, maxPlayers, l.packer, l.codec, l.authStore)
	l.mu.Lock()
	l.rooms[id] = room
	l.mu.Unlock()
	return room
}

func (l *Lobby) GetRoom(id uint64) (*Room, bool) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	r, ok := l.rooms[id]
	return r, ok
}

func (l *Lobby) ListRooms() []RoomSummary {
	l.mu.RLock()
	out := make([]RoomSummary, 0, len(l.rooms))
	for _, r := range l.rooms {
		out = append(out, r.Summary())
	}
	l.mu.RUnlock()

	sort.Slice(out, func(i, j int) bool {
		return out[i].RoomID < out[j].RoomID
	})
	return out
}

func (l *Lobby) JoinRoom(roomID uint64, sess *transport.Session, profile *auth.PlayerProfile) (*Room, error) {
	// 若玩家已在旧房间，先安全退出
	if oldID := sess.RoomID(); oldID != 0 && oldID != roomID {
		if oldRoom, ok := l.GetRoom(oldID); ok {
			oldRoom.Leave(sess.UserID())
		}
	}

	room, ok := l.GetRoom(roomID)
	if !ok {
		return nil, fmt.Errorf("game: room %d not found", roomID)
	}
	if err := room.Join(sess, profile); err != nil {
		return nil, err
	}
	return room, nil
}

func (l *Lobby) LeaveCurrentRoom(sess *transport.Session) {
	rid := sess.RoomID()
	uid := sess.UserID()
	if rid == 0 || uid == 0 {
		return
	}
	if room, ok := l.GetRoom(rid); ok {
		room.Leave(uid)
	}
	sess.SetRoomID(0)
}

func (l *Lobby) CloseAll() {
	l.mu.Lock()
	list := make([]*Room, 0, len(l.rooms))
	for _, r := range l.rooms {
		list = append(list, r)
	}
	l.rooms = make(map[uint64]*Room)
	l.mu.Unlock()

	for _, r := range list {
		r.Close()
	}
}
