package game

const (
	ArenaWidth    float32 = 32.0
	ArenaHeight   float32 = 18.0
	TickHz                = 20
	MatchDuration         = 90.0 // 单局时长（秒）
)

// RoomStatus 房间状态
const (
	RoomWaiting  = "waiting"
	RoomPlaying  = "playing"
	RoomFinished = "finished"
)

// BuffDef 肉鸽三选一词条定义。
type BuffDef struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Desc string `json:"desc"`
}

var BuffPool = []BuffDef{
	{ID: "berserk", Name: "狂暴之刃", Desc: "攻击力 +25%"},
	{ID: "vampiric", Name: "吸血契约", Desc: "命中敌人回复 30% 伤害生命"},
	{ID: "haste", Name: "疾风步", Desc: "移动速度 +25%"},
	{ID: "titan", Name: "泰坦体魄", Desc: "最大生命 +50 并立即回复 50 HP"},
	{ID: "crit", Name: "致命暴击", Desc: "35% 概率造成 1.8 倍暴击伤害"},
	{ID: "nova", Name: "奥术新星", Desc: "火球技能冷却 -40%，技能伤害 +35%"},
}

// Wall 场地障碍物（3D 坐标平面矩形，UE 与 TUI 共享同一张地图布局）。
type Wall struct {
	X float32 `json:"x"`
	Y float32 `json:"y"`
	W float32 `json:"w"`
	H float32 `json:"h"`
}

var ArenaWalls = []Wall{
	{X: 7, Y: 4, W: 2, H: 4},
	{X: 23, Y: 4, W: 2, H: 4},
	{X: 7, Y: 11, W: 2, H: 3},
	{X: 23, Y: 11, W: 2, H: 3},
	{X: 15, Y: 8, W: 2, H: 2},
}

// InputMsg 客户端输入意图（MsgInput）。
type InputMsg struct {
	DX     float32 `json:"dx"`
	DY     float32 `json:"dy"`
	Yaw    float32 `json:"yaw"`
	Action string  `json:"action"` // "", "attack", "skill", "dash", "potion"
	Seq    uint32  `json:"seq"`
}

// DraftPickMsg 客户端三选一词条选择（MsgDraftPick）。
type DraftPickMsg struct {
	Choice int `json:"choice"` // 0, 1, 2
}

// DraftOfferPayload 服务端下发肉鸽三选一词条（MsgDraftOffer）。
type DraftOfferPayload struct {
	Reason  string    `json:"reason"`
	Choices []BuffDef `json:"choices"`
}

// PlayerState 玩家实时权威状态（3D 坐标 X/Y/Z/Yaw 供 UE 直接驱动角色，TUI 投影 X/Y）。
type PlayerState struct {
	UserID     uint64   `json:"user_id"`
	Name       string   `json:"name"`
	IsBot      bool     `json:"is_bot"`
	X          float32  `json:"x"`
	Y          float32  `json:"y"`
	Z          float32  `json:"z"`
	Yaw        float32  `json:"yaw"`
	HP         int      `json:"hp"`
	MaxHP      int      `json:"max_hp"`
	ATK        int      `json:"atk"`
	Speed      float32  `json:"speed"`
	Kills      int      `json:"kills"`
	Score      int      `json:"score"`
	GoldEarned int      `json:"gold_earned"`
	Potions    int      `json:"potions"`
	Weapon     string   `json:"weapon"`
	Buffs      []string `json:"buffs"`
	State      string   `json:"state"` // idle, move, attack, skill, dash, dead
	SkillCD    float32  `json:"skill_cd"`
	DashCD     float32  `json:"dash_cd"`
	Alive      bool     `json:"alive"`
	LastSeq    uint32   `json:"last_seq"`
}

type MonsterState struct {
	ID    uint32  `json:"id"`
	Kind  string  `json:"kind"` // slime, golem, boss
	X     float32 `json:"x"`
	Y     float32 `json:"y"`
	Z     float32 `json:"z"`
	HP    int     `json:"hp"`
	MaxHP int     `json:"max_hp"`
	Alive bool    `json:"alive"`
}

type ChestState struct {
	ID     uint32  `json:"id"`
	X      float32 `json:"x"`
	Y      float32 `json:"y"`
	Z      float32 `json:"z"`
	Tier   string  `json:"tier"` // normal, epic
	Opened bool    `json:"opened"`
}

type ProjectileState struct {
	ID      uint32  `json:"id"`
	OwnerID uint64  `json:"owner_id"`
	X       float32 `json:"x"`
	Y       float32 `json:"y"`
	Z       float32 `json:"z"`
	VX      float32 `json:"vx"`
	VY      float32 `json:"vy"`
}

// WorldSnapshot 20Hz 服务端权威世界状态快照（MsgWorldSnapshot）。
type WorldSnapshot struct {
	RoomID      uint64            `json:"room_id"`
	RoomName    string            `json:"room_name"`
	Status      string            `json:"status"`
	Tick        uint64            `json:"tick"`
	TimeLeftSec float32           `json:"time_left"`
	SafeRadius  float32           `json:"safe_radius"`
	SafeCenterX float32           `json:"safe_cx"`
	SafeCenterY float32           `json:"safe_cy"`
	ArenaW      float32           `json:"arena_w"`
	ArenaH      float32           `json:"arena_h"`
	Walls       []Wall            `json:"walls,omitempty"`
	Players     []PlayerState     `json:"players"`
	Monsters    []MonsterState    `json:"monsters"`
	Chests      []ChestState      `json:"chests"`
	Projectiles []ProjectileState `json:"projectiles"`
	Events      []string          `json:"events,omitempty"`
}

type MatchStanding struct {
	Rank       int    `json:"rank"`
	UserID     uint64 `json:"user_id"`
	Name       string `json:"name"`
	IsBot      bool   `json:"is_bot"`
	Kills      int    `json:"kills"`
	Score      int    `json:"score"`
	GoldReward int    `json:"gold_reward"`
	XPReward   int    `json:"xp_reward"`
	LootItem   string `json:"loot_item,omitempty"`
}

type MatchOverPayload struct {
	RoomID     uint64          `json:"room_id"`
	WinnerID   uint64          `json:"winner_id"`
	WinnerName string          `json:"winner_name"`
	Reason     string          `json:"reason"`
	Standings  []MatchStanding `json:"standings"`
}

type RoomSummary struct {
	RoomID     uint64 `json:"room_id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Players    int    `json:"players"`
	Bots       int    `json:"bots"`
	MaxPlayers int    `json:"max_players"`
}
