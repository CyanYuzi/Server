package game

import (
	"rogue-arena/internal/auth"
	"rogue-arena/internal/protocol"
	"rogue-arena/internal/transport"
)

// AuthReq / AuthResp 注册与登录协议结构。
type AuthReq struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type AuthResp struct {
	Profile *auth.PlayerProfile `json:"profile"`
	Shop    []auth.ItemDef      `json:"shop"`
}

type ItemOpReq struct {
	ItemID string `json:"item_id"`
}

type UpgradeReq struct {
	Stat string `json:"stat"` // "hp", "atk", "speed"
}

type CreateRoomReq struct {
	Name       string `json:"name"`
	MaxPlayers int    `json:"max_players"`
}

type RoomIDReq struct {
	RoomID uint64 `json:"room_id"`
}

type AddBotReq struct {
	Count int `json:"count"`
}

// RegisterHandlers 将认证、商店持久化、大厅多房间与局内实时对战全部挂载到 transport.Router。
func RegisterHandlers(srv *transport.Server, store *auth.Store, lobby *Lobby) {
	// 鉴权中间件：自动拦截所有未登录会话对游戏业务的访问
	requireAuth := func(next transport.HandlerFunc) transport.HandlerFunc {
		return func(ctx *transport.Context) {
			if ctx.Session.UserID() == 0 {
				_ = ctx.ReplyError(401, "please login first")
				return
			}
			next(ctx)
		}
	}

	// 断线自动离开房间，防止僵尸角色滞留战局
	srv.SetOnDisconnect(func(s *transport.Session) {
		lobby.LeaveCurrentRoom(s)
	})

	// 1. 注册 / 登录
	srv.Router.Handle(protocol.MsgRegisterReq, func(ctx *transport.Context) {
		var req AuthReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		profile, err := store.Register(req.Username, req.Password)
		if err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		ctx.Session.SetUsername(profile.Username)
		srv.Conns.BindUser(profile.UserID, ctx.Session)
		_ = ctx.Reply(protocol.MsgRegisterResp, AuthResp{Profile: profile, Shop: auth.ShopCatalog})
	})

	srv.Router.Handle(protocol.MsgLoginReq, func(ctx *transport.Context) {
		var req AuthReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		profile, err := store.Login(req.Username, req.Password)
		if err != nil {
			_ = ctx.ReplyError(401, err.Error())
			return
		}
		ctx.Session.SetUsername(profile.Username)
		srv.Conns.BindUser(profile.UserID, ctx.Session)
		_ = ctx.Reply(protocol.MsgLoginResp, AuthResp{Profile: profile, Shop: auth.ShopCatalog})
	})

	// 2. 档案、商店购买、穿戴装备、天赋升级（全部需要鉴权）
	srv.Router.Handle(protocol.MsgProfileReq, func(ctx *transport.Context) {
		profile, err := store.GetProfile(ctx.Session.UserID())
		if err != nil {
			_ = ctx.ReplyError(404, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgProfileResp, AuthResp{Profile: profile, Shop: auth.ShopCatalog})
	}, requireAuth)

	srv.Router.Handle(protocol.MsgShopBuyReq, func(ctx *transport.Context) {
		var req ItemOpReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		profile, err := store.BuyItem(ctx.Session.UserID(), req.ItemID)
		if err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgShopBuyResp, AuthResp{Profile: profile, Shop: auth.ShopCatalog})
	}, requireAuth)

	srv.Router.Handle(protocol.MsgEquipReq, func(ctx *transport.Context) {
		var req ItemOpReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		profile, err := store.EquipItem(ctx.Session.UserID(), req.ItemID)
		if err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgEquipResp, AuthResp{Profile: profile, Shop: auth.ShopCatalog})
	}, requireAuth)

	srv.Router.Handle(protocol.MsgUpgradeReq, func(ctx *transport.Context) {
		var req UpgradeReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		profile, err := store.UpgradeStat(ctx.Session.UserID(), req.Stat)
		if err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgUpgradeResp, AuthResp{Profile: profile, Shop: auth.ShopCatalog})
	}, requireAuth)

	// 3. 大厅多房间管理
	srv.Router.Handle(protocol.MsgRoomListReq, func(ctx *transport.Context) {
		_ = ctx.Reply(protocol.MsgRoomListResp, map[string]any{
			"rooms":  lobby.ListRooms(),
			"online": srv.Conns.Count(),
		})
	}, requireAuth)

	srv.Router.Handle(protocol.MsgCreateRoomReq, func(ctx *transport.Context) {
		var req CreateRoomReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		room := lobby.CreateRoom(req.Name, req.MaxPlayers)
		_ = ctx.Reply(protocol.MsgCreateRoomRsp, room.Summary())
	}, requireAuth)

	srv.Router.Handle(protocol.MsgJoinRoomReq, func(ctx *transport.Context) {
		var req RoomIDReq
		if err := ctx.Bind(&req); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		profile, err := store.GetProfile(ctx.Session.UserID())
		if err != nil {
			_ = ctx.ReplyError(404, err.Error())
			return
		}
		room, err := lobby.JoinRoom(req.RoomID, ctx.Session, profile)
		if err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgJoinRoomResp, room.Summary())
	}, requireAuth)

	srv.Router.Handle(protocol.MsgLeaveRoomReq, func(ctx *transport.Context) {
		lobby.LeaveCurrentRoom(ctx.Session)
		_ = ctx.Reply(protocol.MsgLeaveRoomResp, map[string]bool{"ok": true})
	}, requireAuth)

	srv.Router.Handle(protocol.MsgAddBotReq, func(ctx *transport.Context) {
		rid := ctx.Session.RoomID()
		room, ok := lobby.GetRoom(rid)
		if !ok {
			_ = ctx.ReplyError(400, "not in a room")
			return
		}
		var req AddBotReq
		_ = ctx.Bind(&req)
		if req.Count <= 0 {
			req.Count = 1
		}
		if err := room.AddBots(req.Count); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgAddBotResp, room.Summary())
	}, requireAuth)

	srv.Router.Handle(protocol.MsgStartMatchReq, func(ctx *transport.Context) {
		rid := ctx.Session.RoomID()
		room, ok := lobby.GetRoom(rid)
		if !ok {
			_ = ctx.ReplyError(400, "not in a room")
			return
		}
		if err := room.StartMatch(); err != nil {
			_ = ctx.ReplyError(400, err.Error())
			return
		}
		_ = ctx.Reply(protocol.MsgStartMatchRsp, room.Summary())
	}, requireAuth)

	// 4. 局内高频实时输入与肉鸽词条选择（只投递 Room Actor 邮箱，零锁零阻塞）
	srv.Router.Handle(protocol.MsgInput, func(ctx *transport.Context) {
		rid := ctx.Session.RoomID()
		room, ok := lobby.GetRoom(rid)
		if !ok {
			return
		}
		var inp InputMsg
		if err := ctx.Bind(&inp); err != nil {
			return
		}
		inp.Seq = ctx.Frame.SeqID
		room.EnqueueInput(ctx.Session.UserID(), inp)
	}, requireAuth)

	srv.Router.Handle(protocol.MsgDraftPick, func(ctx *transport.Context) {
		rid := ctx.Session.RoomID()
		room, ok := lobby.GetRoom(rid)
		if !ok {
			return
		}
		var pick DraftPickMsg
		if err := ctx.Bind(&pick); err != nil {
			return
		}
		room.EnqueueDraftPick(ctx.Session.UserID(), pick.Choice)
	}, requireAuth)
}
