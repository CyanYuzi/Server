package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"rogue-arena/internal/auth"
	"rogue-arena/internal/config"
	"rogue-arena/internal/game"
	"rogue-arena/internal/protocol"
	"rogue-arena/internal/transport"
)

func main() {
	addr := flag.String("addr", ":9100", "TCP 监听地址")
	dataPath := flag.String("data", "data/players.json", "玩家账号与装备持久化文件路径")
	maxConns := flag.Int("max-conns", 2048, "最大并发 TCP 连接数")
	readTimeout := flag.Duration("read-timeout", 45*time.Second, "客户端心跳读超时时间")
	writeTimeout := flag.Duration("write-timeout", 5*time.Second, "单次写超时时间")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")
	fmt.Println("===============================================================")
	fmt.Println("   RogueArena Server - 多房间 20Hz 肉鸽对战实时联机服务端")
	fmt.Println("  ", wm.BannerLine())
	fmt.Printf("   Go Runtime: %s | OS/Arch: %s/%s\n", runtime.Version(), runtime.GOOS, runtime.GOARCH)
	fmt.Printf("   Listen: %s | Data: %s | MaxConns: %d\n", *addr, *dataPath, *maxConns)
	fmt.Println("===============================================================")

	store, err := auth.OpenStore(*dataPath)
	if err != nil {
		log.Fatalf("open auth store failed: %v", err)
	}

	packer := protocol.NewBinaryPacker(protocol.DefaultMaxPayload)
	codec := protocol.JSONCodec{}
	srv := transport.NewServer(transport.ServerConfig{
		Addr:          *addr,
		MaxConns:      *maxConns,
		SendQueueSize: 128,
		ReadTimeout:   *readTimeout,
		WriteTimeout:  *writeTimeout,
		Packer:        packer,
		Codec:         codec,
	})

	// 全局耗时与控制信令日志中间件（跳过高频 MsgInput / MsgPing 避免刷屏）
	srv.Router.Use(func(next transport.HandlerFunc) transport.HandlerFunc {
		return func(ctx *transport.Context) {
			mt := ctx.Frame.MsgType
			if mt == protocol.MsgInput || mt == protocol.MsgPing {
				next(ctx)
				return
			}
			t0 := time.Now()
			next(ctx)
			log.Printf("[REQ] sess=%d user=%d msg=0x%02x seq=%d cost=%v",
				ctx.Session.ID(), ctx.Session.UserID(), uint8(mt), ctx.Frame.SeqID, time.Since(t0))
		}
	})

	lobby := game.NewLobby(packer, codec, store)
	game.RegisterHandlers(srv, store, lobby)

	// 捕获退出信号实现优雅停机
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("[SERVER] received signal %v, shutting down gracefully...", sig)
		_ = srv.Close()
		lobby.CloseAll()
	}()

	log.Printf("[SERVER] RogueArena listening on %s (20Hz authoritative tick, 15B binary framing)", *addr)
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("server error: %v", err)
	}
	log.Println("[SERVER] exited cleanly")
}
