package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"rogue-arena/internal/auth"
	"rogue-arena/internal/config"
	"rogue-arena/internal/game"
	"rogue-arena/internal/protocol"
)

// ANSI 颜色常量
const (
	cReset   = "\033[0m"
	cBold    = "\033[1m"
	cDim     = "\033[2m"
	cRed     = "\033[31m"
	cGreen   = "\033[32m"
	cYellow  = "\033[33m"
	cBlue    = "\033[34m"
	cMagenta = "\033[35m"
	cCyan    = "\033[36m"
	cWhite   = "\033[37m"
	cBGreen  = "\033[92m"
	cBYellow = "\033[93m"
	cBCyan   = "\033[96m"
	cBRed    = "\033[91m"
)

type netClient struct {
	conn    net.Conn
	br      *bufio.Reader
	packer  *protocol.BinaryPacker
	writeMu sync.Mutex
	seq     atomic.Uint32

	// 同步 RPC 等待表（大厅菜单用）
	pendingMu sync.Mutex
	pending   map[uint32]chan *protocol.Frame

	// 实时游戏状态共享（收包协程写，TUI 渲染读取）
	stateMu  sync.RWMutex
	profile  *auth.PlayerProfile
	shop     []auth.ItemDef
	snapshot *game.WorldSnapshot
	draft    *game.DraftOfferPayload
	matchEnd *game.MatchOverPayload
	lastErr  string
	rttMs    float64
	walls    []game.Wall

	pingMu   sync.Mutex
	pingSent map[uint32]time.Time
	closed   chan struct{}
}

func dialServer(addr string) (*netClient, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	c := &netClient{
		conn:     conn,
		br:       bufio.NewReaderSize(conn, 16*1024),
		packer:   protocol.NewBinaryPacker(protocol.DefaultMaxPayload),
		pending:  make(map[uint32]chan *protocol.Frame),
		pingSent: make(map[uint32]time.Time),
		walls:    game.ArenaWalls,
		closed:   make(chan struct{}),
	}
	go c.readLoop()
	go c.pingLoop()
	return c, nil
}

func (c *netClient) Close() {
	select {
	case <-c.closed:
	default:
		close(c.closed)
		_ = c.conn.Close()
	}
}

func (c *netClient) send(mt protocol.MsgType, body any) (uint32, error) {
	var payload []byte
	var flags uint8
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, err
		}
		payload = b
		flags = protocol.FlagJSON
	}
	seq := c.seq.Add(1)
	raw, err := c.packer.Pack(&protocol.Frame{
		Version: protocol.CurrentVersion,
		MsgType: mt,
		Flags:   flags,
		SeqID:   seq,
		Payload: payload,
	})
	if err != nil {
		return 0, err
	}
	c.writeMu.Lock()
	_, err = c.conn.Write(raw)
	c.writeMu.Unlock()
	return seq, err
}

func (c *netClient) call(mt protocol.MsgType, body any) (*protocol.Frame, error) {
	ch := make(chan *protocol.Frame, 1)
	var payload []byte
	var flags uint8
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, err
		}
		payload = b
		flags = protocol.FlagJSON
	}
	seq := c.seq.Add(1)
	c.pendingMu.Lock()
	c.pending[seq] = ch
	c.pendingMu.Unlock()

	raw, err := c.packer.Pack(&protocol.Frame{
		Version: protocol.CurrentVersion,
		MsgType: mt,
		Flags:   flags,
		SeqID:   seq,
		Payload: payload,
	})
	if err != nil {
		return nil, err
	}
	c.writeMu.Lock()
	_, err = c.conn.Write(raw)
	c.writeMu.Unlock()
	if err != nil {
		return nil, err
	}

	select {
	case resp := <-ch:
		return resp, nil
	case <-c.closed:
		return nil, fmt.Errorf("connection closed")
	case <-time.After(5 * time.Second):
		c.pendingMu.Lock()
		delete(c.pending, seq)
		c.pendingMu.Unlock()
		return nil, fmt.Errorf("request timeout")
	}
}

func (c *netClient) pingLoop() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-c.closed:
			return
		case <-ticker.C:
			t0 := time.Now()
			seq, err := c.send(protocol.MsgPing, nil)
			if err == nil {
				c.pingMu.Lock()
				c.pingSent[seq] = t0
				c.pingMu.Unlock()
			}
		}
	}
}

func (c *netClient) readLoop() {
	defer c.Close()
	for {
		f, err := c.packer.Unpack(c.br)
		if err != nil {
			return
		}
		switch f.MsgType {
		case protocol.MsgPong:
			c.pingMu.Lock()
			if t0, ok := c.pingSent[f.SeqID]; ok {
				ms := float64(time.Since(t0).Microseconds()) / 1000.0
				delete(c.pingSent, f.SeqID)
				c.pingMu.Unlock()
				c.stateMu.Lock()
				c.rttMs = ms
				c.stateMu.Unlock()
			} else {
				c.pingMu.Unlock()
			}
			continue
		case protocol.MsgWorldSnapshot:
			var snap game.WorldSnapshot
			if json.Unmarshal(f.Payload, &snap) == nil {
				c.stateMu.Lock()
				c.snapshot = &snap
				if len(snap.Walls) > 0 {
					c.walls = snap.Walls
				}
				if snap.Status == game.RoomPlaying {
					c.matchEnd = nil
				}
				c.stateMu.Unlock()
			}
			continue
		case protocol.MsgDraftOffer:
			var offer game.DraftOfferPayload
			if json.Unmarshal(f.Payload, &offer) == nil {
				c.stateMu.Lock()
				c.draft = &offer
				c.stateMu.Unlock()
			}
			continue
		case protocol.MsgMatchOver:
			var over game.MatchOverPayload
			if json.Unmarshal(f.Payload, &over) == nil {
				c.stateMu.Lock()
				c.matchEnd = &over
				c.draft = nil
				c.stateMu.Unlock()
			}
			continue
		}

		// 若有同步调用在等待该 SeqID，直接交付
		c.pendingMu.Lock()
		ch, ok := c.pending[f.SeqID]
		if ok {
			delete(c.pending, f.SeqID)
		}
		c.pendingMu.Unlock()
		if ok {
			ch <- f
			continue
		}

		if f.MsgType == protocol.MsgError {
			var ep struct {
				Message string `json:"message"`
			}
			_ = json.Unmarshal(f.Payload, &ep)
			c.stateMu.Lock()
			c.lastErr = ep.Message
			c.stateMu.Unlock()
		}
	}
}

func main() {
	addr := flag.String("addr", "127.0.0.1:9100", "游戏服务端 TCP 地址")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")
	client, err := dialServer(*addr)
	if err != nil {
		fmt.Printf("%s连接服务端 %s 失败: %v%s\n", cBRed, *addr, err, cReset)
		os.Exit(1)
	}
	defer client.Close()

	stdin := bufio.NewReader(os.Stdin)
	fmt.Printf("%s=============================================================%s\n", cBCyan, cReset)
	fmt.Printf("%s   RogueArena - 肉鸽对战多房间联机客户端 (15B TCP 二进制协议)%s\n", cBold+cBYellow, cReset)
	fmt.Printf("   %s%s%s\n", cBGreen, wm.BannerLine(), cReset)
	fmt.Printf("   已连接服务端: %s\n", *addr)
	fmt.Printf("%s=============================================================%s\n", cBCyan, cReset)

	// 1. 登录 / 注册循环
	for {
		fmt.Print("\n请选择: [1] 登录已有账号  [2] 注册新账号  [0] 退出 > ")
		choice := readLine(stdin)
		if choice == "0" {
			return
		}
		if choice != "1" && choice != "2" {
			continue
		}
		fmt.Print("用户名 (2~20 字符): ")
		user := readLine(stdin)
		fmt.Print("密码 (4~64 字符): ")
		pass := readLine(stdin)

		mt := protocol.MsgLoginReq
		if choice == "2" {
			mt = protocol.MsgRegisterReq
		}
		resp, err := client.call(mt, game.AuthReq{Username: user, Password: pass})
		if err != nil {
			fmt.Printf("%s通信失败: %v%s\n", cBRed, err, cReset)
			continue
		}
		if resp.MsgType == protocol.MsgError {
			fmt.Printf("%s失败: %s%s\n", cBRed, parseErrMsg(resp.Payload), cReset)
			continue
		}
		var ar game.AuthResp
		_ = json.Unmarshal(resp.Payload, &ar)
		client.stateMu.Lock()
		client.profile = ar.Profile
		client.shop = ar.Shop
		client.stateMu.Unlock()
		fmt.Printf("%s欢迎回来，%s (Lv.%d | 金币: %d | 胜场: %d/%d)%s\n",
			cBGreen, ar.Profile.Username, ar.Profile.Level, ar.Profile.Gold, ar.Profile.Wins, ar.Profile.Matches, cReset)
		break
	}

	// 2. 大厅主菜单循环
	for {
		client.refreshProfile()
		p := client.getProfile()
		fmt.Printf("\n%s---------------- 大厅菜单 | %s (Lv.%d) ----------------%s\n", cBCyan, p.Username, p.Level, cReset)
		fmt.Printf("  属性: HP=%d  ATK=%d  SPD=%.1f | 金币=%s%dG%s | 武器=%s 护甲=%s\n",
			p.EffectiveMaxHP, p.EffectiveATK, p.EffectiveSpeed, cBYellow, p.Gold, cReset, p.EquippedWeapon, emptyDash(p.EquippedArmor))
		fmt.Println("  [1] 查看房间列表并加入战斗")
		fmt.Println("  [2] 创建新房间并进入")
		fmt.Println("  [3] 局外工坊商店（买装备 / 买药水 / 穿戴 / 永久升级属性）")
		fmt.Println("  [4] 查看角色背包与战绩详情")
		fmt.Println("  [0] 退出游戏")
		fmt.Print("请输入编号 > ")

		switch readLine(stdin) {
		case "0":
			return
		case "1":
			resp, err := client.call(protocol.MsgRoomListReq, nil)
			if err != nil || resp.MsgType == protocol.MsgError {
				fmt.Printf("%s拉取房间失败%s\n", cBRed, cReset)
				continue
			}
			var lr struct {
				Rooms  []game.RoomSummary `json:"rooms"`
				Online int                `json:"online"`
			}
			_ = json.Unmarshal(resp.Payload, &lr)
			fmt.Printf("\n当前在线连接: %d\n", lr.Online)
			for _, r := range lr.Rooms {
				fmt.Printf("  [房间 #%d] %-20s | 状态: %-8s | 玩家: %d (Bot:%d) / %d\n",
					r.RoomID, r.Name, r.Status, r.Players, r.Bots, r.MaxPlayers)
			}
			fmt.Print("输入要加入的房间号 (回车取消) > ")
			idStr := readLine(stdin)
			rid, err := strconv.ParseUint(idStr, 10, 64)
			if err != nil || rid == 0 {
				continue
			}
			if joinResp, err := client.call(protocol.MsgJoinRoomReq, game.RoomIDReq{RoomID: rid}); err != nil || joinResp.MsgType == protocol.MsgError {
				fmt.Printf("%s加入失败: %v %s%s\n", cBRed, err, parseErrMsg(safePayload(joinResp)), cReset)
				continue
			}
			runArenaLoop(client, wm)
		case "2":
			fmt.Print("输入新房间名称 (直接回车用默认名) > ")
			rname := readLine(stdin)
			cResp, err := client.call(protocol.MsgCreateRoomReq, game.CreateRoomReq{Name: rname, MaxPlayers: 8})
			if err != nil || cResp.MsgType == protocol.MsgError {
				fmt.Printf("%s创建失败%s\n", cBRed, cReset)
				continue
			}
			var sum game.RoomSummary
			_ = json.Unmarshal(cResp.Payload, &sum)
			if joinResp, err := client.call(protocol.MsgJoinRoomReq, game.RoomIDReq{RoomID: sum.RoomID}); err != nil || joinResp.MsgType == protocol.MsgError {
				fmt.Printf("%s进入房间失败%s\n", cBRed, cReset)
				continue
			}
			runArenaLoop(client, wm)
		case "3":
			runShopMenu(client, stdin)
		case "4":
			printProfileDetail(p)
		}
	}
}

func runShopMenu(c *netClient, stdin *bufio.Reader) {
	for {
		p := c.getProfile()
		c.stateMu.RLock()
		shop := append([]auth.ItemDef(nil), c.shop...)
		c.stateMu.RUnlock()

		fmt.Printf("\n%s========== 局外工坊与商店 (当前金币: %dG) ==========%s\n", cBYellow, p.Gold, cReset)
		for i, item := range shop {
			fmt.Printf("  [%d] %-10s (%-10s) 价格:%3dG | %s\n", i+1, item.Name, item.ID, item.Price, item.Desc)
		}
		fmt.Printf("  [U] 永久升级基础属性 (每次 %dG：hp+20 / atk+4 / speed+0.6)\n", auth.UpgradeCost)
		fmt.Println("  [E] 切换穿戴已拥有装备")
		fmt.Println("  [0] 返回大厅")
		fmt.Print("请选择 > ")
		in := strings.ToLower(readLine(stdin))
		if in == "0" || in == "" {
			return
		}
		if in == "u" {
			fmt.Print("输入升级属性 (hp / atk / speed) > ")
			stat := strings.ToLower(readLine(stdin))
			resp, err := c.call(protocol.MsgUpgradeReq, game.UpgradeReq{Stat: stat})
			handleProfileUpdateResp(c, resp, err, "属性强化成功并已持久化落盘！")
			continue
		}
		if in == "e" {
			fmt.Print("输入装备 ID (如 iron_blade / flame_sword / leather_vest) > ")
			id := readLine(stdin)
			resp, err := c.call(protocol.MsgEquipReq, game.ItemOpReq{ItemID: id})
			handleProfileUpdateResp(c, resp, err, "装备穿戴成功并已落盘！")
			continue
		}
		if idx, err := strconv.Atoi(in); err == nil && idx >= 1 && idx <= len(shop) {
			resp, err := c.call(protocol.MsgShopBuyReq, game.ItemOpReq{ItemID: shop[idx-1].ID})
			handleProfileUpdateResp(c, resp, err, "购买成功并已持久化落盘！")
		}
	}
}

func handleProfileUpdateResp(c *netClient, resp *protocol.Frame, err error, okMsg string) {
	if err != nil {
		fmt.Printf("%s请求失败: %v%s\n", cBRed, err, cReset)
		return
	}
	if resp.MsgType == protocol.MsgError {
		fmt.Printf("%s操作失败: %s%s\n", cBRed, parseErrMsg(resp.Payload), cReset)
		return
	}
	var ar game.AuthResp
	if json.Unmarshal(resp.Payload, &ar) == nil && ar.Profile != nil {
		c.stateMu.Lock()
		c.profile = ar.Profile
		c.stateMu.Unlock()
		fmt.Printf("%s%s (剩余金币: %dG | ATK:%d | MaxHP:%d)%s\n",
			cBGreen, okMsg, ar.Profile.Gold, ar.Profile.EffectiveATK, ar.Profile.EffectiveMaxHP, cReset)
	}
}

func printProfileDetail(p *auth.PlayerProfile) {
	fmt.Printf("\n%s=== 角色档案 ===%s\n", cBCyan, cReset)
	fmt.Printf("  用户ID: %d | 角色名: %s | 等级: Lv.%d (XP:%d) | 胜场: %d/%d | 金币: %dG\n",
		p.UserID, p.Username, p.Level, p.XP, p.Wins, p.Matches, p.Gold)
	fmt.Printf("  基础属性: HP=%d ATK=%d SPD=%.1f | 生效属性: HP=%d ATK=%d\n",
		p.BaseMaxHP, p.BaseATK, p.BaseSpeed, p.EffectiveMaxHP, p.EffectiveATK)
	fmt.Printf("  当前装备: 武器=%s | 护甲=%s\n", p.EquippedWeapon, emptyDash(p.EquippedArmor))
	fmt.Println("  背包物品:")
	for _, it := range p.Inventory {
		fmt.Printf("    - %s (%s) × %d\n", it.Name, it.ItemID, it.Count)
	}
}

func (c *netClient) refreshProfile() {
	resp, err := c.call(protocol.MsgProfileReq, nil)
	if err == nil && resp.MsgType == protocol.MsgProfileResp {
		var ar game.AuthResp
		if json.Unmarshal(resp.Payload, &ar) == nil && ar.Profile != nil {
			c.stateMu.Lock()
			c.profile = ar.Profile
			c.stateMu.Unlock()
		}
	}
}

func (c *netClient) getProfile() *auth.PlayerProfile {
	c.stateMu.RLock()
	defer c.stateMu.RUnlock()
	return c.profile
}

// runArenaLoop 进入 20Hz 彩色 2D 俯视竞技场，支持单键即时响应（Raw Mode）。
func runArenaLoop(c *netClient, wm config.Watermark) {
	restore := enableRawMode()
	defer restore()

	// 捕获 Ctrl+C 确保终端恢复正常模式
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	defer signal.Stop(sigCh)

	fmt.Print("\033[?25l\033[2J") // 隐藏光标并清屏
	defer fmt.Print("\033[?25h\033[0m\033[2J\033[H")

	keyCh := make(chan byte, 32)
	stopKeys := make(chan struct{})
	go func() {
		var b [1]byte
		for {
			n, err := os.Stdin.Read(b[:])
			if err != nil || n == 0 {
				return
			}
			select {
			case keyCh <- b[0]:
			case <-stopKeys:
				return
			default:
			}
		}
	}()
	defer close(stopKeys)

	renderTicker := time.NewTicker(66 * time.Millisecond) // ~15 FPS 丝滑刷新
	defer renderTicker.Stop()

	var lastDX, lastDY float32
	for {
		select {
		case <-c.closed:
			return
		case <-sigCh:
			_, _ = c.send(protocol.MsgLeaveRoomReq, nil)
			return
		case k := <-keyCh:
			switch k {
			case 'x', 'X', 27: // X 或 ESC 退出房间回大厅
				_, _ = c.send(protocol.MsgLeaveRoomReq, nil)
				c.stateMu.Lock()
				c.snapshot = nil
				c.draft = nil
				c.matchEnd = nil
				c.stateMu.Unlock()
				return
			case 'b', 'B':
				_, _ = c.send(protocol.MsgAddBotReq, game.AddBotReq{Count: 1})
			case 'g', 'G':
				_, _ = c.send(protocol.MsgStartMatchReq, nil)
			case '1', '2', '3':
				c.stateMu.Lock()
				hasDraft := c.draft != nil
				c.draft = nil
				c.stateMu.Unlock()
				if hasDraft {
					_, _ = c.send(protocol.MsgDraftPick, game.DraftPickMsg{Choice: int(k - '1')})
				}
			case 'w', 'W':
				lastDX, lastDY = 0, -1
				_, _ = c.send(protocol.MsgInput, game.InputMsg{DX: 0, DY: -1})
			case 's', 'S':
				lastDX, lastDY = 0, 1
				_, _ = c.send(protocol.MsgInput, game.InputMsg{DX: 0, DY: 1})
			case 'a', 'A':
				lastDX, lastDY = -1, 0
				_, _ = c.send(protocol.MsgInput, game.InputMsg{DX: -1, DY: 0})
			case 'd', 'D':
				lastDX, lastDY = 1, 0
				_, _ = c.send(protocol.MsgInput, game.InputMsg{DX: 1, DY: 0})
			case 'j', 'J', ' ':
				_, _ = c.send(protocol.MsgInput, game.InputMsg{DX: lastDX, DY: lastDY, Action: "attack"})
			case 'k', 'K':
				_, _ = c.send(protocol.MsgInput, game.InputMsg{DX: lastDX, DY: lastDY, Action: "skill"})
			case 'l', 'L':
				_, _ = c.send(protocol.MsgInput, game.InputMsg{DX: lastDX, DY: lastDY, Action: "dash"})
			case 'q', 'Q':
				_, _ = c.send(protocol.MsgInput, game.InputMsg{Action: "potion"})
			}
		case <-renderTicker.C:
			renderArenaFrame(c, wm)
		}
	}
}

func renderArenaFrame(c *netClient, wm config.Watermark) {
	c.stateMu.RLock()
	snap := c.snapshot
	draft := c.draft
	over := c.matchEnd
	prof := c.profile
	rtt := c.rttMs
	walls := c.walls
	c.stateMu.RUnlock()

	var sb strings.Builder
	sb.WriteString("\033[H")
	if snap == nil {
		sb.WriteString("正在等待房间快照...\r\n")
		fmt.Print(sb.String())
		return
	}

	const W = 32
	const H = 18

	// 顶部状态栏 + 水印
	sb.WriteString(fmt.Sprintf("%s%s  %s | 房间#%d %s | 状态:%s | 剩余:%.0fs | 安全圈R:%.1f | RTT:%.1fms%s\033[K\r\n",
		cBold+cBCyan, wm.BannerLine(), cReset+cBYellow,
		snap.RoomID, snap.RoomName, snap.Status, snap.TimeLeftSec, snap.SafeRadius, rtt, cReset))

	// 构建 32x18 渲染网格
	grid := make([][]string, H)
	for y := 0; y < H; y++ {
		grid[y] = make([]string, W)
		for x := 0; x < W; x++ {
			dx := float32(x) - snap.SafeCenterX
			dy := float32(y) - snap.SafeCenterY
			if dx*dx+dy*dy > snap.SafeRadius*snap.SafeRadius {
				grid[y][x] = cRed + "~" + cReset
			} else {
				grid[y][x] = cDim + "." + cReset
			}
		}
	}

	// 掩体墙
	for _, w := range walls {
		for y := int(w.Y); y < int(w.Y+w.H) && y < H; y++ {
			for x := int(w.X); x < int(w.X+w.W) && x < W; x++ {
				if x >= 0 && y >= 0 {
					grid[y][x] = cWhite + "#" + cReset
				}
			}
		}
	}

	// 宝箱
	for _, ch := range snap.Chests {
		x, y := clampGrid(ch.X, ch.Y, W, H)
		if ch.Tier == "epic" {
			grid[y][x] = cBold + cBYellow + "*" + cReset
		} else {
			grid[y][x] = cYellow + "$" + cReset
		}
	}

	// 野怪
	for _, m := range snap.Monsters {
		x, y := clampGrid(m.X, m.Y, W, H)
		sym := "s"
		col := cRed
		if m.Kind == "golem" {
			sym = "G"
		} else if m.Kind == "boss" {
			sym = "B"
			col = cBold + cMagenta
		}
		grid[y][x] = col + sym + cReset
	}

	// 火球弹道
	for _, pr := range snap.Projectiles {
		x, y := clampGrid(pr.X, pr.Y, W, H)
		grid[y][x] = cBold + cBRed + "o" + cReset
	}

	// 玩家与 Bot
	var me *game.PlayerState
	for i := range snap.Players {
		pl := &snap.Players[i]
		if prof != nil && pl.UserID == prof.UserID {
			me = pl
		}
		if !pl.Alive {
			continue
		}
		x, y := clampGrid(pl.X, pl.Y, W, H)
		if me == pl {
			grid[y][x] = cBold + cBGreen + "@" + cReset
		} else if pl.IsBot {
			grid[y][x] = cBold + cBYellow + "A" + cReset
		} else {
			grid[y][x] = cBold + cBCyan + "P" + cReset
		}
	}

	// 右侧 HUD 行准备
	hud := buildHUDLines(snap, me)

	sb.WriteString("+" + strings.Repeat("-", W) + "+  " + cBold + "战局 HUD 与实时排行榜" + cReset + "\033[K\r\n")
	for y := 0; y < H; y++ {
		sb.WriteString("|")
		for x := 0; x < W; x++ {
			sb.WriteString(grid[y][x])
		}
		sb.WriteString("|  ")
		if y < len(hud) {
			sb.WriteString(hud[y])
		}
		sb.WriteString("\033[K\r\n")
	}
	sb.WriteString("+" + strings.Repeat("-", W) + "+\033[K\r\n")

	// 操作栏
	sb.WriteString(fmt.Sprintf("%s操作:%s WASD移动 | J/空格普攻 | K火球 | L冲刺 | Q喝血瓶 | B加AI Bot | G开局/重开 | X退回大厅\033[K\r\n", cBold, cReset))
	sb.WriteString(fmt.Sprintf("%s图例:%s %s@%s自己 %sP%s玩家 %sA%sAI %ss/G/B%s野怪 %s$/*%s宝箱 %so%s火球 %s#%s墙 %s~%s毒圈\033[K\r\n",
		cDim, cReset, cBGreen, cReset, cBCyan, cReset, cBYellow, cReset, cRed, cReset, cYellow, cReset, cBRed, cReset, cWhite, cReset, cRed, cReset))

	// 肉鸽三选一词条弹窗
	if draft != nil && len(draft.Choices) == 3 {
		sb.WriteString(fmt.Sprintf("\r\n%s★ %s ★%s\033[K\r\n", cBold+cBYellow, draft.Reason, cReset))
		for i, ch := range draft.Choices {
			sb.WriteString(fmt.Sprintf("  %s[%d] %s%s — %s\033[K\r\n", cBGreen, i+1, ch.Name, cReset, ch.Desc))
		}
	} else {
		sb.WriteString("\033[K\r\n\033[K\r\n\033[K\r\n\033[K\r\n")
	}

	// 对局结算弹窗
	if over != nil {
		sb.WriteString(fmt.Sprintf("%s🏆 对局结束：%s (胜者: %s) — 按 G 再开一局 / 按 X 回大厅逛商店%s\033[K\r\n",
			cBold+cBYellow, over.Reason, over.WinnerName, cReset))
		for _, st := range over.Standings {
			if st.Rank > 4 {
				break
			}
			sb.WriteString(fmt.Sprintf("  #%d %-10s 击杀:%d 积分:%d 奖励:+%dG +%dXP %s\033[K\r\n",
				st.Rank, st.Name, st.Kills, st.Score, st.GoldReward, st.XPReward, st.LootItem))
		}
	} else {
		sb.WriteString("\033[K\r\n\033[K\r\n\033[K\r\n\033[K\r\n\033[K\r\n")
	}

	fmt.Print(sb.String())
}

func buildHUDLines(snap *game.WorldSnapshot, me *game.PlayerState) []string {
	lines := make([]string, 0, 18)
	if me != nil {
		bar := hpBar(me.HP, me.MaxHP, 14)
		lines = append(lines, fmt.Sprintf("自己: %s%s%s  HP %s %d/%d", cBGreen, me.Name, cReset, bar, me.HP, me.MaxHP))
		lines = append(lines, fmt.Sprintf("ATK:%d | SPD:%.1f | 血瓶:%d | 位置:(%.1f,%.1f,%.1f)", me.ATK, me.Speed, me.Potions, me.X, me.Y, me.Z))
		lines = append(lines, fmt.Sprintf("火球CD:%.1fs | 冲刺CD:%.1fs | 击杀:%d 积分:%d", me.SkillCD, me.DashCD, me.Kills, me.Score))
		buffStr := "无"
		if len(me.Buffs) > 0 {
			buffStr = strings.Join(me.Buffs, " · ")
		}
		lines = append(lines, fmt.Sprintf("肉鸽词条: %s%s%s", cBYellow, buffStr, cReset))
	} else {
		lines = append(lines, "观察者模式")
	}

	lines = append(lines, cDim+"--- 排行榜 ---"+cReset)
	players := append([]game.PlayerState(nil), snap.Players...)
	sort.Slice(players, func(i, j int) bool {
		if players[i].Score != players[j].Score {
			return players[i].Score > players[j].Score
		}
		return players[i].HP > players[j].HP
	})
	for i, pl := range players {
		if i >= 5 {
			break
		}
		status := cBGreen + "活" + cReset
		if !pl.Alive {
			status = cRed + "亡" + cReset
		}
		lines = append(lines, fmt.Sprintf("  %d. %-8s [%s] HP:%3d 杀:%d 分:%d", i+1, pl.Name, status, pl.HP, pl.Kills, pl.Score))
	}

	lines = append(lines, cDim+"--- 实时战报 ---"+cReset)
	for _, ev := range snap.Events {
		lines = append(lines, "  "+ev)
	}
	return lines
}

func hpBar(hp, maxHP, width int) string {
	if maxHP <= 0 {
		maxHP = 1
	}
	fill := hp * width / maxHP
	if fill < 0 {
		fill = 0
	}
	if fill > width {
		fill = width
	}
	col := cBGreen
	if hp*3 < maxHP {
		col = cBRed
	} else if hp*2 < maxHP {
		col = cBYellow
	}
	return "[" + col + strings.Repeat("█", fill) + cDim + strings.Repeat("-", width-fill) + cReset + "]"
}

func clampGrid(x, y float32, w, h int) (int, int) {
	gx := int(x)
	gy := int(y)
	if gx < 0 {
		gx = 0
	}
	if gx >= w {
		gx = w - 1
	}
	if gy < 0 {
		gy = 0
	}
	if gy >= h {
		gy = h - 1
	}
	return gx, gy
}

func enableRawMode() func() {
	cmd := exec.Command("stty", "-f", "/dev/tty", "raw", "-echo")
	if err := cmd.Run(); err != nil {
		// Linux fallback
		_ = exec.Command("stty", "-F", "/dev/tty", "raw", "-echo").Run()
	}
	return func() {
		if err := exec.Command("stty", "-f", "/dev/tty", "sane").Run(); err != nil {
			_ = exec.Command("stty", "-F", "/dev/tty", "sane").Run()
		}
	}
}

func readLine(r *bufio.Reader) string {
	s, _ := r.ReadString('\n')
	return strings.TrimSpace(s)
}

func parseErrMsg(payload []byte) string {
	var ep struct {
		Message string `json:"message"`
	}
	if json.Unmarshal(payload, &ep) == nil && ep.Message != "" {
		return ep.Message
	}
	return string(payload)
}

func safePayload(f *protocol.Frame) []byte {
	if f == nil {
		return nil
	}
	return f.Payload
}

func emptyDash(s string) string {
	if s == "" {
		return "无"
	}
	return s
}
