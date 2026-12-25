package transport

import (
	"fmt"
	"sync"

	"rogue-arena/internal/protocol"
)

// ErrorPayload 统一错误响应负载（MsgError）。
type ErrorPayload struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// Context 封装单次入站请求上下文，贯穿中间件与业务 Handler。
type Context struct {
	Session *Session
	Frame   *protocol.Frame
	Codec   protocol.Codec
}

// Bind 将当前帧的 Payload 反序列化到目标结构体。
func (c *Context) Bind(v any) error {
	if len(c.Frame.Payload) == 0 {
		return nil
	}
	return c.Codec.Unmarshal(c.Frame.Payload, v)
}

// Reply 序列化业务响应，沿用原请求的 SeqID 异步写回客户端。
func (c *Context) Reply(msgType protocol.MsgType, v any) error {
	var payload []byte
	var flags uint8
	if v != nil {
		b, err := c.Codec.Marshal(v)
		if err != nil {
			return fmt.Errorf("transport: marshal reply: %w", err)
		}
		payload = b
		flags = c.Codec.Flag()
	}
	ok := c.Session.SendFrame(&protocol.Frame{
		Version: protocol.CurrentVersion,
		MsgType: msgType,
		Flags:   flags,
		SeqID:   c.Frame.SeqID,
		Payload: payload,
	})
	if !ok {
		return fmt.Errorf("transport: send buffer full or session closed")
	}
	return nil
}

// ReplyError 快捷返回统一错误帧。
func (c *Context) ReplyError(code int, msg string) error {
	return c.Reply(protocol.MsgError, ErrorPayload{Code: code, Message: msg})
}

// HandlerFunc 业务处理函数签名。
type HandlerFunc func(ctx *Context)

// MiddlewareFunc 洋葱模型中间件签名（借鉴 easytcp/router.go）。
type MiddlewareFunc func(next HandlerFunc) HandlerFunc

// Router 按 MsgType 分发请求，支持全局中间件与单路由中间件。
type Router struct {
	mu                sync.RWMutex
	handlers          map[protocol.MsgType]HandlerFunc
	routeMiddlewares  map[protocol.MsgType][]MiddlewareFunc
	globalMiddlewares []MiddlewareFunc
	notFoundHandler   HandlerFunc
}

func NewRouter() *Router {
	return &Router{
		handlers:         make(map[protocol.MsgType]HandlerFunc),
		routeMiddlewares: make(map[protocol.MsgType][]MiddlewareFunc),
		notFoundHandler: func(ctx *Context) {
			_ = ctx.ReplyError(404, fmt.Sprintf("unknown msg type: 0x%02x", uint8(ctx.Frame.MsgType)))
		},
	}
}

// Use 注册全局中间件（对所有路由生效，按注册顺序由外向内执行）。
func (r *Router) Use(mws ...MiddlewareFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, mw := range mws {
		if mw != nil {
			r.globalMiddlewares = append(r.globalMiddlewares, mw)
		}
	}
}

// Handle 注册指定 MsgType 的处理函数及可选专属中间件（如鉴权拦截）。
func (r *Router) Handle(msgType protocol.MsgType, h HandlerFunc, mws ...MiddlewareFunc) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if h != nil {
		r.handlers[msgType] = h
	}
	if len(mws) > 0 {
		filtered := make([]MiddlewareFunc, 0, len(mws))
		for _, mw := range mws {
			if mw != nil {
				filtered = append(filtered, mw)
			}
		}
		r.routeMiddlewares[msgType] = filtered
	}
}

// Dispatch 按“全局中间件 → 路由中间件 → Handler”的洋葱链执行请求。
func (r *Router) Dispatch(ctx *Context) {
	r.mu.RLock()
	h := r.handlers[ctx.Frame.MsgType]
	if h == nil {
		h = r.notFoundHandler
	}
	mws := make([]MiddlewareFunc, 0, len(r.globalMiddlewares)+len(r.routeMiddlewares[ctx.Frame.MsgType]))
	mws = append(mws, r.globalMiddlewares...)
	mws = append(mws, r.routeMiddlewares[ctx.Frame.MsgType]...)
	r.mu.RUnlock()

	wrapped := h
	for i := len(mws) - 1; i >= 0; i-- {
		wrapped = mws[i](wrapped)
	}
	wrapped(ctx)
}
