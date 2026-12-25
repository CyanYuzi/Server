package game

import (
	"fmt"
	"math"
	"math/rand"
	"sort"
	"sync/atomic"
	"time"

	"rogue-arena/internal/auth"
	"rogue-arena/internal/protocol"
	"rogue-arena/internal/transport"
)

// roomMsg 房间 Actor 邮箱消息接口：所有跨协程交互均经由 inbox 串行化，保证房间内零锁。
type roomMsg any

type joinRoomMsg struct {
	sess    *transport.Session
	profile *auth.PlayerProfile
	resp    chan error
}

type leaveRoomMsg struct {
	userID uint64
}

type addBotMsg struct {
	count int
	resp  chan error
}

type startMatchMsg struct {
	resp chan error
}

type playerInputMsg struct {
	userID uint64
	input  InputMsg
}

type draftPickMsg struct {
	userID uint64
	choice int
}

type playerEntity struct {
	session    *transport.Session // Bot 时为 nil
	state      PlayerState
	pendingInp *InputMsg
	attackCD   float32
	vampiric   bool
	critChance float32
	novaBonus  bool
	draft      []BuffDef // 当前待选的 3 张肉鸽词条
	botThinkCD float32
	botDirX    float32
	botDirY    float32
}

type projectileEntity struct {
	state ProjectileState
	dmg   int
	ttl   float32
}

type monsterEntity struct {
	state    MonsterState
	atk      int
	speed    float32
	attackCD float32
	homeX    float32
	homeY    float32
}

// Room 是独立运行在单 Goroutine 内的 20Hz 无锁 Actor 游戏房间。
type Room struct {
	id         uint64
	name       string
	maxPlayers int
	packer     protocol.Packer
	codec      protocol.Codec
	authStore  *auth.Store

	inbox  chan roomMsg
	stopCh chan struct{}
	doneCh chan struct{}

	// 供 Lobby 无锁读取的原子摘要计数
	humanCount atomic.Int32
	botCount   atomic.Int32
	statusCode atomic.Int32 // 0=waiting, 1=playing, 2=finished

	// 以下字段全部由 run() 单协程独占访问，绝不需要互斥锁
	rng         *rand.Rand
	status      string
	tick        uint64
	timeLeft    float32
	safeRadius  float32
	nextBotID   uint64
	nextProjID  uint32
	players     map[uint64]*playerEntity
	monsters    []*monsterEntity
	chests      []*ChestState
	projectiles []*projectileEntity
	events      []string
	stormTick   int
}

func NewRoom(id uint64, name string, maxPlayers int, packer protocol.Packer, codec protocol.Codec, store *auth.Store) *Room {
	if maxPlayers <= 1 {
		maxPlayers = 8
	}
	r := &Room{
		id:         id,
		name:       name,
		maxPlayers: maxPlayers,
		packer:     packer,
		codec:      codec,
		authStore:  store,
		inbox:      make(chan roomMsg, 256),
		stopCh:     make(chan struct{}),
		doneCh:     make(chan struct{}),
		rng:        rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)*997)),
		status:     RoomWaiting,
		safeRadius: 22.0,
		nextBotID:  900000 + id*1000,
		players:    make(map[uint64]*playerEntity),
	}
	go r.run()
	return r
}

func (r *Room) ID() uint64 { return r.id }

func (r *Room) Summary() RoomSummary {
	st := RoomWaiting
	switch r.statusCode.Load() {
	case 1:
		st = RoomPlaying
	case 2:
		st = RoomFinished
	}
	return RoomSummary{
		RoomID:     r.id,
		Name:       r.name,
		Status:     st,
		Players:    int(r.humanCount.Load()),
		Bots:       int(r.botCount.Load()),
		MaxPlayers: r.maxPlayers,
	}
}

func (r *Room) Join(sess *transport.Session, profile *auth.PlayerProfile) error {
	resp := make(chan error, 1)
	select {
	case <-r.doneCh:
		return fmt.Errorf("game: room %d closed", r.id)
	case r.inbox <- joinRoomMsg{sess: sess, profile: profile, resp: resp}:
	}
	select {
	case err := <-resp:
		return err
	case <-r.doneCh:
		return fmt.Errorf("game: room %d closed", r.id)
	}
}

func (r *Room) Leave(userID uint64) {
	select {
	case <-r.doneCh:
	case r.inbox <- leaveRoomMsg{userID: userID}:
	default:
	}
}

func (r *Room) AddBots(count int) error {
	resp := make(chan error, 1)
	select {
	case <-r.doneCh:
		return fmt.Errorf("game: room %d closed", r.id)
	case r.inbox <- addBotMsg{count: count, resp: resp}:
	}
	select {
	case err := <-resp:
		return err
	case <-r.doneCh:
		return fmt.Errorf("game: room %d closed", r.id)
	}
}

func (r *Room) StartMatch() error {
	resp := make(chan error, 1)
	select {
	case <-r.doneCh:
		return fmt.Errorf("game: room %d closed", r.id)
	case r.inbox <- startMatchMsg{resp: resp}:
	}
	select {
	case err := <-resp:
		return err
	case <-r.doneCh:
		return fmt.Errorf("game: room %d closed", r.id)
	}
}

// EnqueueInput 非阻塞投递玩家操作输入，避免在网络读协程中卡住。
func (r *Room) EnqueueInput(userID uint64, inp InputMsg) {
	select {
	case r.inbox <- playerInputMsg{userID: userID, input: inp}:
	default:
	}
}

func (r *Room) EnqueueDraftPick(userID uint64, choice int) {
	select {
	case r.inbox <- draftPickMsg{userID: userID, choice: choice}:
	default:
	}
}

func (r *Room) Close() {
	select {
	case <-r.stopCh:
	default:
		close(r.stopCh)
	}
	<-r.doneCh
}

// run 是房间独占的 20Hz Actor 主循环。
func (r *Room) run() {
	defer close(r.doneCh)
	ticker := time.NewTicker(time.Second / TickHz)
	defer ticker.Stop()

	dt := float32(1.0 / float64(TickHz))
	for {
		select {
		case <-r.stopCh:
			return
		case msg := <-r.inbox:
			r.handleMsg(msg)
		case <-ticker.C:
			r.drainInbox()
			r.step(dt)
		}
	}
}

func (r *Room) drainInbox() {
	for i := 0; i < 128; i++ {
		select {
		case msg := <-r.inbox:
			r.handleMsg(msg)
		default:
			return
		}
	}
}

func (r *Room) handleMsg(msg roomMsg) {
	switch m := msg.(type) {
	case joinRoomMsg:
		if _, exists := r.players[m.profile.UserID]; exists {
			// 重连刷新 Session
			r.players[m.profile.UserID].session = m.sess
			m.sess.SetRoomID(r.id)
			m.resp <- nil
			r.broadcastSnapshot()
			return
		}
		if len(r.players) >= r.maxPlayers {
			m.resp <- fmt.Errorf("game: room %d is full (%d/%d)", r.id, len(r.players), r.maxPlayers)
			return
		}
		sx, sy := r.randomSpawnPos()
		potions := 0
		for _, item := range m.profile.Inventory {
			if item.ItemID == "hp_potion" {
				potions = item.Count
			}
		}
		ent := &playerEntity{
			session: m.sess,
			state: PlayerState{
				UserID:  m.profile.UserID,
				Name:    m.profile.Username,
				IsBot:   false,
				X:       sx,
				Y:       sy,
				Z:       0,
				Yaw:     0,
				HP:      m.profile.EffectiveMaxHP,
				MaxHP:   m.profile.EffectiveMaxHP,
				ATK:     m.profile.EffectiveATK,
				Speed:   m.profile.EffectiveSpeed,
				Potions: potions,
				Weapon:  m.profile.EquippedWeapon,
				State:   "idle",
				Alive:   true,
			},
		}
		r.players[m.profile.UserID] = ent
		m.sess.SetRoomID(r.id)
		r.syncCounts()
		r.pushEvent(fmt.Sprintf("%s 加入房间", m.profile.Username))
		m.resp <- nil
		r.broadcastSnapshot()

	case leaveRoomMsg:
		if ent, ok := r.players[m.userID]; ok {
			name := ent.state.Name
			if ent.session != nil {
				ent.session.SetRoomID(0)
			}
			delete(r.players, m.userID)
			r.syncCounts()
			r.pushEvent(fmt.Sprintf("%s 离开房间", name))
			if r.humanCount.Load() == 0 {
				// 无真人玩家时回到等待态并清理 Bot，节约空闲房间 CPU
				r.resetToWaiting()
			}
		}

	case addBotMsg:
		if m.count <= 0 {
			m.count = 1
		}
		added := 0
		for i := 0; i < m.count && len(r.players) < r.maxPlayers; i++ {
			r.nextBotID++
			bid := r.nextBotID
			sx, sy := r.randomSpawnPos()
			bot := &playerEntity{
				state: PlayerState{
					UserID:  bid,
					Name:    fmt.Sprintf("AI-%d", bid%100),
					IsBot:   true,
					X:       sx,
					Y:       sy,
					Z:       0,
					HP:      110,
					MaxHP:   110,
					ATK:     17,
					Speed:   6.0,
					Potions: 1,
					Weapon:  "iron_blade",
					State:   "idle",
					Alive:   true,
				},
			}
			r.players[bid] = bot
			added++
		}
		r.syncCounts()
		if added == 0 {
			m.resp <- fmt.Errorf("game: room %d is full", r.id)
		} else {
			r.pushEvent(fmt.Sprintf("已加入 %d 名 AI 对手", added))
			m.resp <- nil
			r.broadcastSnapshot()
		}

	case startMatchMsg:
		if len(r.players) == 0 {
			m.resp <- fmt.Errorf("game: room has no players")
			return
		}
		r.startMatchInternal()
		m.resp <- nil
		r.broadcastSnapshot()

	case playerInputMsg:
		if ent, ok := r.players[m.userID]; ok && ent.state.Alive {
			inp := m.input
			ent.pendingInp = &inp
		}

	case draftPickMsg:
		if ent, ok := r.players[m.userID]; ok {
			r.applyDraftPick(ent, m.choice)
		}
	}
}

func (r *Room) syncCounts() {
	var h, b int32
	for _, p := range r.players {
		if p.state.IsBot {
			b++
		} else {
			h++
		}
	}
	r.humanCount.Store(h)
	r.botCount.Store(b)
}

func (r *Room) resetToWaiting() {
	r.status = RoomWaiting
	r.statusCode.Store(0)
	r.players = make(map[uint64]*playerEntity)
	r.monsters = nil
	r.chests = nil
	r.projectiles = nil
	r.events = nil
	r.syncCounts()
}

func (r *Room) startMatchInternal() {
	r.status = RoomPlaying
	r.statusCode.Store(1)
	r.tick = 0
	r.timeLeft = MatchDuration
	r.safeRadius = 22.0
	r.projectiles = nil
	r.events = nil
	r.stormTick = 0

	// 重置所有参战者状态与出生点，并下发开局肉鸽三选一词条
	for _, p := range r.players {
		sx, sy := r.randomSpawnPos()
		p.state.X, p.state.Y, p.state.Z = sx, sy, 0
		p.state.HP = p.state.MaxHP
		p.state.Alive = true
		p.state.Kills = 0
		p.state.Score = 0
		p.state.GoldEarned = 0
		p.state.Buffs = nil
		p.state.State = "idle"
		p.state.SkillCD = 0
		p.state.DashCD = 0
		p.attackCD = 0
		p.vampiric = false
		p.critChance = 0
		p.novaBonus = false
		p.draft = nil
		r.offerRoguelikeDraft(p, "开局肉鸽强化：按 1/2/3 选择词条")
	}

	// 生成 5 只野怪 + 1 只精英 Boss
	r.monsters = []*monsterEntity{
		{state: MonsterState{ID: 1, Kind: "slime", X: 4, Y: 4, HP: 65, MaxHP: 65, Alive: true}, atk: 9, speed: 3.2, homeX: 4, homeY: 4},
		{state: MonsterState{ID: 2, Kind: "slime", X: 27, Y: 4, HP: 65, MaxHP: 65, Alive: true}, atk: 9, speed: 3.2, homeX: 27, homeY: 4},
		{state: MonsterState{ID: 3, Kind: "golem", X: 4, Y: 14, HP: 110, MaxHP: 110, Alive: true}, atk: 14, speed: 2.6, homeX: 4, homeY: 14},
		{state: MonsterState{ID: 4, Kind: "golem", X: 27, Y: 14, HP: 110, MaxHP: 110, Alive: true}, atk: 14, speed: 2.6, homeX: 27, homeY: 14},
		{state: MonsterState{ID: 5, Kind: "boss", X: 16, Y: 14, HP: 220, MaxHP: 220, Alive: true}, atk: 20, speed: 3.4, homeX: 16, homeY: 14},
	}

	// 生成 4 个宝箱
	r.chests = []*ChestState{
		{ID: 1, X: 11, Y: 3, Tier: "normal"},
		{ID: 2, X: 20, Y: 3, Tier: "normal"},
		{ID: 3, X: 11, Y: 15, Tier: "normal"},
		{ID: 4, X: 16, Y: 4, Tier: "epic"},
	}

	r.pushEvent("对局开始！击败野怪、开启宝箱获取肉鸽词条，决战安全区！")
}

func (r *Room) step(dt float32) {
	if len(r.players) == 0 {
		return
	}
	if r.status != RoomPlaying {
		return
	}

	r.tick++
	r.timeLeft -= dt
	if r.timeLeft < 0 {
		r.timeLeft = 0
	}

	// 25 秒后安全区开始缓慢收缩
	if r.timeLeft < MatchDuration-25 && r.safeRadius > 4.5 {
		r.safeRadius -= dt * 0.25
		if r.safeRadius < 4.5 {
			r.safeRadius = 4.5
		}
	}

	// 1. 驱动 AI Bot 决策与所有玩家输入
	for _, p := range r.players {
		if !p.state.Alive {
			continue
		}
		if p.attackCD > 0 {
			p.attackCD = maxf(0, p.attackCD-dt)
		}
		if p.state.SkillCD > 0 {
			p.state.SkillCD = maxf(0, p.state.SkillCD-dt)
		}
		if p.state.DashCD > 0 {
			p.state.DashCD = maxf(0, p.state.DashCD-dt)
		}
		if p.state.IsBot {
			r.thinkBot(p, dt)
		}
		r.applyPlayerInput(p, dt)
		r.checkChestPickup(p)
	}

	// 2. 更新弹道（火球技能）碰撞
	r.stepProjectiles(dt)

	// 3. 更新野怪 AI 追击与攻击
	r.stepMonsters(dt)

	// 4. 安全区外毒圈周期扣血（每 1 秒结算一次）
	r.stormTick++
	if r.stormTick >= TickHz {
		r.stormTick = 0
		cx, cy := ArenaWidth/2, ArenaHeight/2
		for _, p := range r.players {
			if !p.state.Alive {
				continue
			}
			if dist(p.state.X, p.state.Y, cx, cy) > r.safeRadius {
				r.damagePlayer(nil, p, 8, "安全区毒圈")
			}
		}
	}

	// 5. 胜负判定
	aliveCount := 0
	var lastSurvivor *playerEntity
	for _, p := range r.players {
		if p.state.Alive {
			aliveCount++
			lastSurvivor = p
		}
	}

	if r.timeLeft <= 0 || (len(r.players) >= 2 && aliveCount <= 1) || (len(r.players) == 1 && aliveCount == 0) {
		reason := "时间结束，按积分结算"
		if len(r.players) >= 2 && aliveCount == 1 && lastSurvivor != nil {
			reason = fmt.Sprintf("%s 成为最后幸存者！", lastSurvivor.state.Name)
		} else if aliveCount == 0 {
			reason = "全员阵亡"
		}
		r.finishMatch(reason)
	}

	r.broadcastSnapshot()
}

func (r *Room) applyPlayerInput(p *playerEntity, dt float32) {
	inp := p.pendingInp
	p.pendingInp = nil
	if inp == nil {
		p.state.State = "idle"
		return
	}
	p.state.LastSeq = inp.Seq
	if inp.Yaw != 0 {
		p.state.Yaw = inp.Yaw
	}

	// 归一化方向移动并校验障碍墙碰撞
	dx, dy := inp.DX, inp.DY
	mag := float32(math.Hypot(float64(dx), float64(dy)))
	if mag > 0.01 {
		dx /= mag
		dy /= mag
		p.state.Yaw = float32(math.Atan2(float64(dy), float64(dx)) * 180 / math.Pi)
		nx := p.state.X + dx*p.state.Speed*dt
		ny := p.state.Y + dy*p.state.Speed*dt
		p.state.X, p.state.Y = r.clampMove(p.state.X, p.state.Y, nx, ny)
		p.state.State = "move"
	} else {
		p.state.State = "idle"
	}

	switch inp.Action {
	case "attack":
		if p.attackCD <= 0 {
			p.attackCD = 0.45
			p.state.State = "attack"
			r.performMeleeAttack(p)
		}
	case "skill":
		if p.state.SkillCD <= 0 {
			cd := float32(3.0)
			dmg := int(float32(p.state.ATK) * 1.35)
			if p.novaBonus {
				cd = 1.8
				dmg = int(float32(dmg) * 1.35)
			}
			p.state.SkillCD = cd
			p.state.State = "skill"
			r.spawnFireball(p, dmg)
		}
	case "dash":
		if p.state.DashCD <= 0 {
			p.state.DashCD = 2.5
			p.state.State = "dash"
			rad := float64(p.state.Yaw) * math.Pi / 180
			nx := p.state.X + float32(math.Cos(rad))*3.2
			ny := p.state.Y + float32(math.Sin(rad))*3.2
			p.state.X, p.state.Y = r.clampMove(p.state.X, p.state.Y, nx, ny)
		}
	case "potion":
		if p.state.Potions > 0 && p.state.HP < p.state.MaxHP {
			if !p.state.IsBot && r.authStore != nil {
				if err := r.authStore.ConsumePotion(p.state.UserID); err != nil {
					return
				}
			}
			p.state.Potions--
			p.state.HP += 45
			if p.state.HP > p.state.MaxHP {
				p.state.HP = p.state.MaxHP
			}
			r.pushEvent(fmt.Sprintf("%s 饮用生命药水 (+45 HP)", p.state.Name))
		}
	}
}

func (r *Room) performMeleeAttack(attacker *playerEntity) {
	const meleeRange float32 = 3.0
	for _, target := range r.players {
		if target == attacker || !target.state.Alive {
			continue
		}
		if dist(attacker.state.X, attacker.state.Y, target.state.X, target.state.Y) <= meleeRange {
			dmg := r.rollDamage(attacker, attacker.state.ATK)
			r.damagePlayer(attacker, target, dmg, "近战斩击")
		}
	}
	for _, m := range r.monsters {
		if !m.state.Alive {
			continue
		}
		if dist(attacker.state.X, attacker.state.Y, m.state.X, m.state.Y) <= meleeRange {
			dmg := r.rollDamage(attacker, attacker.state.ATK)
			r.damageMonster(attacker, m, dmg)
		}
	}
}

func (r *Room) spawnFireball(owner *playerEntity, dmg int) {
	rad := float64(owner.state.Yaw) * math.Pi / 180
	vx := float32(math.Cos(rad)) * 16.0
	vy := float32(math.Sin(rad)) * 16.0
	r.nextProjID++
	r.projectiles = append(r.projectiles, &projectileEntity{
		state: ProjectileState{
			ID:      r.nextProjID,
			OwnerID: owner.state.UserID,
			X:       owner.state.X + float32(math.Cos(rad))*0.8,
			Y:       owner.state.Y + float32(math.Sin(rad))*0.8,
			Z:       0.5,
			VX:      vx,
			VY:      vy,
		},
		dmg: dmg,
		ttl: 1.4,
	})
}

func (r *Room) stepProjectiles(dt float32) {
	kept := r.projectiles[:0]
	for _, proj := range r.projectiles {
		proj.ttl -= dt
		if proj.ttl <= 0 {
			continue
		}
		proj.state.X += proj.state.VX * dt
		proj.state.Y += proj.state.VY * dt
		if proj.state.X < 0.5 || proj.state.X > ArenaWidth-0.5 || proj.state.Y < 0.5 || proj.state.Y > ArenaHeight-0.5 || r.hitsWall(proj.state.X, proj.state.Y) {
			continue
		}

		attacker := r.players[proj.state.OwnerID]
		hit := false
		for _, target := range r.players {
			if target.state.UserID == proj.state.OwnerID || !target.state.Alive {
				continue
			}
			if dist(proj.state.X, proj.state.Y, target.state.X, target.state.Y) <= 1.25 {
				dmg := proj.dmg
				if attacker != nil {
					dmg = r.rollDamage(attacker, dmg)
				}
				r.damagePlayer(attacker, target, dmg, "奥术火球")
				hit = true
				break
			}
		}
		if !hit {
			for _, m := range r.monsters {
				if !m.state.Alive {
					continue
				}
				if dist(proj.state.X, proj.state.Y, m.state.X, m.state.Y) <= 1.35 {
					dmg := proj.dmg
					if attacker != nil {
						dmg = r.rollDamage(attacker, dmg)
					}
					r.damageMonster(attacker, m, dmg)
					hit = true
					break
				}
			}
		}
		if !hit {
			kept = append(kept, proj)
		}
	}
	r.projectiles = kept
}

func (r *Room) stepMonsters(dt float32) {
	for _, m := range r.monsters {
		if !m.state.Alive {
			continue
		}
		if m.attackCD > 0 {
			m.attackCD = maxf(0, m.attackCD-dt)
		}
		var nearest *playerEntity
		bestD := float32(9.0) // 警戒半径
		for _, p := range r.players {
			if !p.state.Alive {
				continue
			}
			d := dist(m.state.X, m.state.Y, p.state.X, p.state.Y)
			if d < bestD {
				bestD = d
				nearest = p
			}
		}
		if nearest == nil {
			continue
		}
		if bestD <= 1.6 {
			if m.attackCD <= 0 {
				m.attackCD = 1.1
				r.damagePlayer(nil, nearest, m.atk, "野怪 "+m.state.Kind)
			}
			continue
		}
		dx := (nearest.state.X - m.state.X) / bestD
		dy := (nearest.state.Y - m.state.Y) / bestD
		nx := m.state.X + dx*m.speed*dt
		ny := m.state.Y + dy*m.speed*dt
		m.state.X, m.state.Y = r.clampMove(m.state.X, m.state.Y, nx, ny)
	}
}

func (r *Room) checkChestPickup(p *playerEntity) {
	for _, c := range r.chests {
		if c.Opened {
			continue
		}
		if dist(p.state.X, p.state.Y, c.X, c.Y) <= 1.4 {
			c.Opened = true
			gold := 25
			heal := 25
			if c.Tier == "epic" {
				gold = 60
				heal = 45
			}
			p.state.GoldEarned += gold
			p.state.Score += gold
			p.state.HP += heal
			if p.state.HP > p.state.MaxHP {
				p.state.HP = p.state.MaxHP
			}
			r.pushEvent(fmt.Sprintf("%s 开启%s宝箱 (+%dG)", p.state.Name, c.Tier, gold))
			r.offerRoguelikeDraft(p, "开启宝箱触发肉鸽三选一")
		}
	}
}

func (r *Room) rollDamage(attacker *playerEntity, base int) int {
	dmg := base
	if attacker != nil && attacker.critChance > 0 && r.rng.Float32() < attacker.critChance {
		dmg = int(float32(dmg) * 1.8)
	}
	if attacker != nil && attacker.vampiric && attacker.state.Alive {
		heal := int(float32(dmg) * 0.30)
		if heal < 1 {
			heal = 1
		}
		attacker.state.HP += heal
		if attacker.state.HP > attacker.state.MaxHP {
			attacker.state.HP = attacker.state.MaxHP
		}
	}
	return dmg
}

func (r *Room) damagePlayer(attacker, target *playerEntity, dmg int, source string) {
	if !target.state.Alive {
		return
	}
	target.state.HP -= dmg
	if target.state.HP > 0 {
		return
	}
	target.state.HP = 0
	target.state.Alive = false
	target.state.State = "dead"
	if attacker != nil {
		attacker.state.Kills++
		attacker.state.Score += 100
		attacker.state.GoldEarned += 50
		r.pushEvent(fmt.Sprintf("%s 用%s击败了 %s (+100分)", attacker.state.Name, source, target.state.Name))
		r.offerRoguelikeDraft(attacker, "击杀对手触发肉鸽词条强化")
	} else {
		r.pushEvent(fmt.Sprintf("%s 被%s淘汰", target.state.Name, source))
	}
}

func (r *Room) damageMonster(attacker *playerEntity, m *monsterEntity, dmg int) {
	if !m.state.Alive {
		return
	}
	m.state.HP -= dmg
	if m.state.HP > 0 {
		return
	}
	m.state.HP = 0
	m.state.Alive = false
	if attacker != nil {
		gold, score := 30, 40
		if m.state.Kind == "boss" {
			gold, score = 90, 120
		} else if m.state.Kind == "golem" {
			gold, score = 45, 60
		}
		attacker.state.Score += score
		attacker.state.GoldEarned += gold
		r.pushEvent(fmt.Sprintf("%s 击杀 %s (+%dG)", attacker.state.Name, m.state.Kind, gold))
		r.offerRoguelikeDraft(attacker, fmt.Sprintf("击杀 %s 获得肉鸽三选一", m.state.Kind))
	}
}

func (r *Room) offerRoguelikeDraft(p *playerEntity, reason string) {
	// 随机抽取 3 张不重复词条
	perm := r.rng.Perm(len(BuffPool))
	choices := []BuffDef{BuffPool[perm[0]], BuffPool[perm[1]], BuffPool[perm[2]]}
	p.draft = choices

	if p.state.IsBot {
		// AI Bot 自动选一张词条
		r.applyDraftPick(p, r.rng.Intn(3))
		return
	}
	if p.session == nil {
		return
	}
	payload, err := r.codec.Marshal(DraftOfferPayload{
		Reason:  reason,
		Choices: choices,
	})
	if err != nil {
		return
	}
	p.session.SendFrame(&protocol.Frame{
		Version: protocol.CurrentVersion,
		MsgType: protocol.MsgDraftOffer,
		Flags:   r.codec.Flag(),
		Payload: payload,
	})
}

func (r *Room) applyDraftPick(p *playerEntity, choice int) {
	if len(p.draft) == 0 || choice < 0 || choice >= len(p.draft) {
		return
	}
	buff := p.draft[choice]
	p.draft = nil
	p.state.Buffs = append(p.state.Buffs, buff.Name)

	switch buff.ID {
	case "berserk":
		p.state.ATK = int(float32(p.state.ATK) * 1.25)
	case "vampiric":
		p.vampiric = true
	case "haste":
		p.state.Speed *= 1.25
	case "titan":
		p.state.MaxHP += 50
		p.state.HP += 50
		if p.state.HP > p.state.MaxHP {
			p.state.HP = p.state.MaxHP
		}
	case "crit":
		p.critChance = 0.35
	case "nova":
		p.novaBonus = true
	}
	r.pushEvent(fmt.Sprintf("%s 激活词条【%s】", p.state.Name, buff.Name))
}

func (r *Room) thinkBot(bot *playerEntity, dt float32) {
	bot.botThinkCD -= dt
	cx, cy := ArenaWidth/2, ArenaHeight/2
	var tx, ty float32
	hasTarget := false
	action := ""

	// 优先往安全区内收缩
	if dist(bot.state.X, bot.state.Y, cx, cy) > r.safeRadius-2.0 {
		tx, ty = cx, cy
		hasTarget = true
	}

	// 残血喝药
	if bot.state.HP < bot.state.MaxHP/2 && bot.state.Potions > 0 {
		action = "potion"
	}

	// 寻找最近的宝箱、野怪或对手
	if !hasTarget {
		bestD := float32(999)
		for _, c := range r.chests {
			if c.Opened {
				continue
			}
			if d := dist(bot.state.X, bot.state.Y, c.X, c.Y); d < bestD {
				bestD, tx, ty, hasTarget = d, c.X, c.Y, true
			}
		}
		for _, other := range r.players {
			if other == bot || !other.state.Alive {
				continue
			}
			d := dist(bot.state.X, bot.state.Y, other.state.X, other.state.Y)
			if d < bestD {
				bestD, tx, ty, hasTarget = d, other.state.X, other.state.Y, true
				if action == "" && d <= 2.8 {
					action = "attack"
				} else if action == "" && d <= 10.0 && bot.state.SkillCD <= 0 {
					action = "skill"
				}
			}
		}
		for _, m := range r.monsters {
			if !m.state.Alive {
				continue
			}
			d := dist(bot.state.X, bot.state.Y, m.state.X, m.state.Y)
			if d < bestD {
				bestD, tx, ty, hasTarget = d, m.state.X, m.state.Y, true
				if action == "" && d <= 2.8 {
					action = "attack"
				}
			}
		}
	}

	if hasTarget {
		bot.botDirX = tx - bot.state.X
		bot.botDirY = ty - bot.state.Y
	} else if bot.botThinkCD <= 0 {
		bot.botThinkCD = 1.2
		ang := r.rng.Float64() * 2 * math.Pi
		bot.botDirX = float32(math.Cos(ang))
		bot.botDirY = float32(math.Sin(ang))
	}

	bot.pendingInp = &InputMsg{
		DX:     bot.botDirX,
		DY:     bot.botDirY,
		Action: action,
	}
}

func (r *Room) finishMatch(reason string) {
	r.status = RoomFinished
	r.statusCode.Store(2)

	list := make([]*playerEntity, 0, len(r.players))
	for _, p := range r.players {
		list = append(list, p)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].state.Alive != list[j].state.Alive {
			return list[i].state.Alive
		}
		if list[i].state.Score != list[j].state.Score {
			return list[i].state.Score > list[j].state.Score
		}
		return list[i].state.Kills > list[j].state.Kills
	})

	standings := make([]MatchStanding, 0, len(list))
	var winnerID uint64
	var winnerName string
	for idx, p := range list {
		won := idx == 0
		if won {
			winnerID = p.state.UserID
			winnerName = p.state.Name
		}
		goldReward := p.state.GoldEarned + 30
		xpReward := 40 + p.state.Kills*25
		loot := ""
		if won {
			goldReward += 60
			xpReward += 50
			loot = "hp_potion"
		}
		if !p.state.IsBot && r.authStore != nil {
			_, _ = r.authStore.RecordMatchReward(p.state.UserID, won, goldReward, xpReward, loot)
		}
		standings = append(standings, MatchStanding{
			Rank:       idx + 1,
			UserID:     p.state.UserID,
			Name:       p.state.Name,
			IsBot:      p.state.IsBot,
			Kills:      p.state.Kills,
			Score:      p.state.Score,
			GoldReward: goldReward,
			XPReward:   xpReward,
			LootItem:   loot,
		})
	}

	payload, err := r.codec.Marshal(MatchOverPayload{
		RoomID:     r.id,
		WinnerID:   winnerID,
		WinnerName: winnerName,
		Reason:     reason,
		Standings:  standings,
	})
	if err != nil {
		return
	}
	raw, err := r.packer.Pack(&protocol.Frame{
		Version: protocol.CurrentVersion,
		MsgType: protocol.MsgMatchOver,
		Flags:   r.codec.Flag(),
		Payload: payload,
	})
	if err != nil {
		return
	}
	for _, p := range r.players {
		if p.session != nil {
			p.session.TrySend(raw)
		}
	}
}

// broadcastSnapshot 单次序列化世界快照 + 单次封包，全房所有真人 Session 共享只读切片非阻塞发送。
func (r *Room) broadcastSnapshot() {
	if r.humanCount.Load() == 0 {
		return
	}

	snap := WorldSnapshot{
		RoomID:      r.id,
		RoomName:    r.name,
		Status:      r.status,
		Tick:        r.tick,
		TimeLeftSec: r.timeLeft,
		SafeRadius:  r.safeRadius,
		SafeCenterX: ArenaWidth / 2,
		SafeCenterY: ArenaHeight / 2,
		ArenaW:      ArenaWidth,
		ArenaH:      ArenaHeight,
		Players:     make([]PlayerState, 0, len(r.players)),
		Monsters:    make([]MonsterState, 0, len(r.monsters)),
		Chests:      make([]ChestState, 0, len(r.chests)),
		Projectiles: make([]ProjectileState, 0, len(r.projectiles)),
		Events:      r.events,
	}
	if r.tick <= 2 {
		snap.Walls = ArenaWalls
	}
	for _, p := range r.players {
		snap.Players = append(snap.Players, p.state)
	}
	for _, m := range r.monsters {
		if m.state.Alive {
			snap.Monsters = append(snap.Monsters, m.state)
		}
	}
	for _, c := range r.chests {
		if !c.Opened {
			snap.Chests = append(snap.Chests, *c)
		}
	}
	for _, pr := range r.projectiles {
		snap.Projectiles = append(snap.Projectiles, pr.state)
	}

	payload, err := r.codec.Marshal(snap)
	if err != nil {
		return
	}
	raw, err := r.packer.Pack(&protocol.Frame{
		Version: protocol.CurrentVersion,
		MsgType: protocol.MsgWorldSnapshot,
		Flags:   r.codec.Flag(),
		Payload: payload,
	})
	if err != nil {
		return
	}

	for _, p := range r.players {
		if p.session != nil {
			p.session.TrySend(raw)
		}
	}
}

func (r *Room) pushEvent(ev string) {
	r.events = append(r.events, ev)
	if len(r.events) > 5 {
		r.events = r.events[len(r.events)-5:]
	}
}

func (r *Room) randomSpawnPos() (float32, float32) {
	for i := 0; i < 32; i++ {
		x := 2.0 + r.rng.Float32()*(ArenaWidth-4.0)
		y := 2.0 + r.rng.Float32()*(ArenaHeight-4.0)
		if !r.hitsWall(x, y) {
			return x, y
		}
	}
	return 2.0, 2.0
}

func (r *Room) hitsWall(x, y float32) bool {
	for _, w := range ArenaWalls {
		if x >= w.X-0.35 && x <= w.X+w.W+0.35 && y >= w.Y-0.35 && y <= w.Y+w.H+0.35 {
			return true
		}
	}
	return false
}

func (r *Room) clampMove(ox, oy, nx, ny float32) (float32, float32) {
	if nx < 1 {
		nx = 1
	} else if nx > ArenaWidth-1 {
		nx = ArenaWidth - 1
	}
	if ny < 1 {
		ny = 1
	} else if ny > ArenaHeight-1 {
		ny = ArenaHeight - 1
	}
	if !r.hitsWall(nx, ny) {
		return nx, ny
	}
	// 贴墙滑动：分别尝试只走 X 或只走 Y
	if !r.hitsWall(nx, oy) {
		return nx, oy
	}
	if !r.hitsWall(ox, ny) {
		return ox, ny
	}
	return ox, oy
}

func dist(x1, y1, x2, y2 float32) float32 {
	return float32(math.Hypot(float64(x1-x2), float64(y1-y2)))
}

func maxf(a, b float32) float32 {
	if a > b {
		return a
	}
	return b
}
