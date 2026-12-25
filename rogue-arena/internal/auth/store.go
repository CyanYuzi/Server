package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

var (
	ErrInvalidCredentials = errors.New("auth: invalid username or password")
	ErrUsernameTaken      = errors.New("auth: username already exists")
	ErrInvalidInput       = errors.New("auth: invalid username or password format")
	ErrUserNotFound       = errors.New("auth: user not found")
	ErrItemNotFound       = errors.New("auth: item not found")
	ErrNotOwned           = errors.New("auth: item not owned")
	ErrInsufficientGold   = errors.New("auth: insufficient gold")
	ErrNoPotion           = errors.New("auth: no hp_potion available")
)

const UpgradeCost = 80

type diskSnapshot struct {
	NextUserID uint64          `json:"next_user_id"`
	Players    []*PlayerRecord `json:"players"`
}

// Store 负责账号认证、角色属性/背包物品管理与原子文件持久化（tmp + fsync + Rename）。
type Store struct {
	mu         sync.RWMutex
	filePath   string
	nextUserID uint64
	byID       map[uint64]*PlayerRecord
	byName     map[string]*PlayerRecord
}

// OpenStore 打开或初始化玩家持久化存储；filePath 为空时运行在纯内存模式（便于压测）。
func OpenStore(filePath string) (*Store, error) {
	s := &Store{
		filePath:   filePath,
		nextUserID: 1001,
		byID:       make(map[uint64]*PlayerRecord),
		byName:     make(map[string]*PlayerRecord),
	}
	if filePath == "" {
		return s, nil
	}
	if err := os.MkdirAll(filepath.Dir(filePath), 0o755); err != nil {
		return nil, err
	}

	raw, err := os.ReadFile(filePath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return s, nil
		}
		return nil, err
	}
	if len(raw) == 0 {
		return s, nil
	}

	var snap diskSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, fmt.Errorf("auth: decode players snapshot: %w", err)
	}
	if snap.NextUserID > s.nextUserID {
		s.nextUserID = snap.NextUserID
	}
	for _, rec := range snap.Players {
		if rec.Inventory == nil {
			rec.Inventory = make(map[string]int)
		}
		s.byID[rec.UserID] = rec
		s.byName[rec.Username] = rec
	}
	return s, nil
}

func generateSalt() (string, error) {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return hex.EncodeToString(b), nil
}

func hashPassword(salt, password string) string {
	sum := sha256.Sum256([]byte(salt + ":" + password))
	return hex.EncodeToString(sum[:])
}

// saveLocked 采用「写临时文件 → fsync 刷物理盘 → 原子 Rename 替换」持久化，杜绝崩溃写半截损坏。
func (s *Store) saveLocked() error {
	if s.filePath == "" {
		return nil
	}
	snap := diskSnapshot{
		NextUserID: s.nextUserID,
		Players:    make([]*PlayerRecord, 0, len(s.byID)),
	}
	for _, rec := range s.byID {
		snap.Players = append(snap.Players, rec)
	}

	data, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}

	tmpPath := s.filePath + ".tmp"
	f, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return os.Rename(tmpPath, s.filePath)
}

func (s *Store) Register(username, password string) (*PlayerProfile, error) {
	username = strings.TrimSpace(username)
	if len(username) < 2 || len(username) > 20 || len(password) < 4 || len(password) > 64 {
		return nil, ErrInvalidInput
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, exists := s.byName[username]; exists {
		return nil, ErrUsernameTaken
	}

	salt, err := generateSalt()
	if err != nil {
		return nil, err
	}
	uid := s.nextUserID
	s.nextUserID++

	rec := &PlayerRecord{
		UserID:         uid,
		Username:       username,
		Salt:           salt,
		PasswordHash:   hashPassword(salt, password),
		Level:          1,
		XP:             0,
		Gold:           150, // 新手启动资金，方便直接体验商店购买装备与药水
		BaseMaxHP:      120,
		BaseATK:        20,
		BaseSpeed:      7.0,
		EquippedWeapon: "iron_blade",
		Inventory: map[string]int{
			"iron_blade": 1,
			"hp_potion":  2,
		},
	}
	s.byID[uid] = rec
	s.byName[username] = rec

	if err := s.saveLocked(); err != nil {
		delete(s.byID, uid)
		delete(s.byName, username)
		return nil, err
	}
	return rec.ToProfile(), nil
}

func (s *Store) Login(username, password string) (*PlayerProfile, error) {
	username = strings.TrimSpace(username)
	s.mu.RLock()
	rec, ok := s.byName[username]
	if !ok {
		s.mu.RUnlock()
		return nil, ErrInvalidCredentials
	}
	expected := rec.PasswordHash
	salt := rec.Salt
	profile := rec.ToProfile()
	s.mu.RUnlock()

	actual := hashPassword(salt, password)
	if subtle.ConstantTimeCompare([]byte(actual), []byte(expected)) != 1 {
		return nil, ErrInvalidCredentials
	}
	return profile, nil
}

func (s *Store) GetProfile(userID uint64) (*PlayerProfile, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.byID[userID]
	if !ok {
		return nil, ErrUserNotFound
	}
	return rec.ToProfile(), nil
}

func (s *Store) BuyItem(userID uint64, itemID string) (*PlayerProfile, error) {
	def, ok := LookupItem(itemID)
	if !ok {
		return nil, ErrItemNotFound
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[userID]
	if !ok {
		return nil, ErrUserNotFound
	}
	if rec.Gold < def.Price {
		return nil, ErrInsufficientGold
	}
	rec.Gold -= def.Price
	rec.Inventory[def.ID]++
	// 购买新武器/护甲时自动装备，提升上手体验
	if def.Kind == ItemKindWeapon {
		rec.EquippedWeapon = def.ID
	} else if def.Kind == ItemKindArmor {
		rec.EquippedArmor = def.ID
	}
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return rec.ToProfile(), nil
}

func (s *Store) EquipItem(userID uint64, itemID string) (*PlayerProfile, error) {
	def, ok := LookupItem(itemID)
	if !ok {
		return nil, ErrItemNotFound
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[userID]
	if !ok {
		return nil, ErrUserNotFound
	}
	if rec.Inventory[itemID] <= 0 {
		return nil, ErrNotOwned
	}
	switch def.Kind {
	case ItemKindWeapon:
		rec.EquippedWeapon = itemID
	case ItemKindArmor:
		rec.EquippedArmor = itemID
	default:
		return nil, ErrInvalidInput
	}
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return rec.ToProfile(), nil
}

// UpgradeStat 永久强化基础天赋属性（hp / atk / speed）。
func (s *Store) UpgradeStat(userID uint64, stat string) (*PlayerProfile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[userID]
	if !ok {
		return nil, ErrUserNotFound
	}
	if rec.Gold < UpgradeCost {
		return nil, ErrInsufficientGold
	}
	switch stat {
	case "hp":
		rec.BaseMaxHP += 20
	case "atk":
		rec.BaseATK += 4
	case "speed":
		rec.BaseSpeed += 0.6
	default:
		return nil, ErrInvalidInput
	}
	rec.Gold -= UpgradeCost
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return rec.ToProfile(), nil
}

// ConsumePotion 局内使用生命药水，扣减持久化背包并落盘。
func (s *Store) ConsumePotion(userID uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[userID]
	if !ok {
		return ErrUserNotFound
	}
	if rec.Inventory["hp_potion"] <= 0 {
		return ErrNoPotion
	}
	rec.Inventory["hp_potion"]--
	if rec.Inventory["hp_potion"] == 0 {
		delete(rec.Inventory, "hp_potion")
	}
	return s.saveLocked()
}

// RecordMatchReward 对局结束后结算金币、经验、升级属性加成与战利品掉落。
func (s *Store) RecordMatchReward(userID uint64, won bool, goldDelta, xpDelta int, lootItemID string) (*PlayerProfile, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	rec, ok := s.byID[userID]
	if !ok {
		return nil, ErrUserNotFound
	}
	rec.Matches++
	if won {
		rec.Wins++
	}
	if goldDelta > 0 {
		rec.Gold += goldDelta
	}
	if xpDelta > 0 {
		rec.XP += xpDelta
		for rec.XP >= rec.Level*100 {
			rec.XP -= rec.Level * 100
			rec.Level++
			rec.BaseMaxHP += 10
			rec.BaseATK += 2
		}
	}
	if lootItemID != "" {
		if _, ok := LookupItem(lootItemID); ok {
			rec.Inventory[lootItemID]++
		}
	}
	if err := s.saveLocked(); err != nil {
		return nil, err
	}
	return rec.ToProfile(), nil
}
