package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"net"
	"os"
	"runtime"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"rogue-arena/internal/auth"
	"rogue-arena/internal/config"
	"rogue-arena/internal/game"
	"rogue-arena/internal/protocol"
	"rogue-arena/internal/transport"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9100", "目标游戏服务端 TCP 地址")
	selfHost := flag.Bool("self", false, "在进程内临时拉起服务端执行一键压测（纯内存模式）")
	rooms := flag.Int("rooms", 25, "压测创建的隔离房间数量")
	botsPerRoom := flag.Int("bots-per-room", 20, "每个房间接入的真实 TCP 并发 Bot 数")
	duration := flag.Duration("duration", 6*time.Second, "持续压测时长")
	inputHz := flag.Int("input-hz", 10, "每个 Bot 每秒发送的操作输入频率 (Hz)")
	flag.Parse()

	totalBots := (*rooms) * (*botsPerRoom)
	wm := config.LoadWatermark("configs/watermark.local.json")
	fmt.Println("===============================================================")
	fmt.Println("   RogueArena BotBench - 多房间并发 TCP 联机压测工具")
	fmt.Println("  ", wm.BannerLine())
	fmt.Println("===============================================================")

	targetAddr := *addr
	var embeddedSrv *transport.Server
	var embeddedLobby *game.Lobby
	if *selfHost {
		store, _ := auth.OpenStore("")
		packer := protocol.NewBinaryPacker(protocol.DefaultMaxPayload)
		codec := protocol.JSONCodec{}
		embeddedSrv = transport.NewServer(transport.ServerConfig{
			MaxConns:      totalBots + 256,
			SendQueueSize: 128,
			ReadTimeout:   30 * time.Second,
			WriteTimeout:  5 * time.Second,
			Packer:        packer,
			Codec:         codec,
		})
		embeddedLobby = game.NewLobby(packer, codec, store)
		game.RegisterHandlers(embeddedSrv, store, embeddedLobby)

		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			fmt.Printf("listen error: %v\n", err)
			os.Exit(1)
		}
		targetAddr = ln.Addr().String()
		go func() { _ = embeddedSrv.Serve(ln) }()
		defer func() {
			_ = embeddedSrv.Close()
			embeddedLobby.CloseAll()
		}()
		fmt.Printf("[模式] 内置服务端一键压测 | 监听: %s\n", targetAddr)
	} else {
		fmt.Printf("[模式] 远程服务端压测 | 目标: %s\n", targetAddr)
	}

	fmt.Printf("[规模] 房间数: %d | 每房并发连接: %d | 总 TCP 连接: %d | 时长: %v | 输入频率: %d Hz\n",
		*rooms, *botsPerRoom, totalBots, *duration, *inputHz)

	// 1. 先由 1 个控制客户端注册登录并创建指定数量房间
	roomIDs, err := prepareRooms(targetAddr, *rooms, *botsPerRoom)
	if err != nil {
		fmt.Printf("[错误] 初始化压测房间失败: %v\n", err)
		os.Exit(1)
	}

	var (
		connected     atomic.Int64
		connErrors    atomic.Int64
		framesSent    atomic.Int64
		framesRecv    atomic.Int64
		snapshotsRecv atomic.Int64
		rttMu         sync.Mutex
		rtts          = make([]time.Duration, 0, totalBots*5)
	)

	stopCh := make(chan struct{})
	var wg sync.WaitGroup

	// 分批平滑建连（每 20 个连接停顿 12ms），避免瞬间千级并发打满 macOS 默认 128 的 TCP SYN Backlog
	for rIdx, rid := range roomIDs {
		for b := 0; b < *botsPerRoom; b++ {
			wg.Add(1)
			botSeq := rIdx*(*botsPerRoom) + b
			if botSeq > 0 && botSeq%20 == 0 {
				time.Sleep(12 * time.Millisecond)
			}
			go func(roomID uint64, id int, isLeader bool) {
				defer wg.Done()
				runBenchBot(
					targetAddr, roomID, id, isLeader, *inputHz, stopCh,
					&connected, &connErrors, &framesSent, &framesRecv, &snapshotsRecv,
					&rttMu, &rtts,
				)
			}(rid, botSeq, b == 0)
		}
	}

	startWall := time.Now()
	time.Sleep(*duration)
	close(stopCh)
	wg.Wait()
	elapsed := time.Since(startWall)

	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)

	totalFrames := framesSent.Load() + framesRecv.Load()
	pps := float64(totalFrames) / elapsed.Seconds()

	fmt.Println("\n==================== 压测结果报告 ====================")
	fmt.Printf("  成功建立长连接    : %d / %d (失败: %d)\n", connected.Load(), totalBots, connErrors.Load())
	fmt.Printf("  实际运行时长      : %v\n", elapsed.Round(time.Millisecond))
	fmt.Printf("  总发送帧数        : %d\n", framesSent.Load())
	fmt.Printf("  总接收帧数        : %d (其中 20Hz 快照: %d)\n", framesRecv.Load(), snapshotsRecv.Load())
	fmt.Printf("  双向帧吞吐 (PPS)  : %.0f frames/s\n", pps)
	if len(rtts) > 0 {
		sort.Slice(rtts, func(i, j int) bool { return rtts[i] < rtts[j] })
		var sum time.Duration
		for _, d := range rtts {
			sum += d
		}
		avg := sum / time.Duration(len(rtts))
		p50 := rtts[len(rtts)*50/100]
		p95 := rtts[len(rtts)*95/100]
		p99 := rtts[len(rtts)*99/100]
		fmt.Printf("  心跳 RTT 延迟     : samples=%d | avg=%v | P50=%v | P95=%v | P99=%v\n",
			len(rtts), avg.Round(time.Microsecond), p50.Round(time.Microsecond), p95.Round(time.Microsecond), p99.Round(time.Microsecond))
	}
	fmt.Printf("  进程堆内存 (Alloc): %.2f MB | 峰值系统内存 (Sys): %.2f MB\n",
		float64(ms.Alloc)/(1024*1024), float64(ms.Sys)/(1024*1024))
	fmt.Println("======================================================")
}

func prepareRooms(addr string, roomCount, botsPerRoom int) ([]uint64, error) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	br := bufio.NewReaderSize(conn, 8192)
	packer := protocol.NewBinaryPacker(protocol.DefaultMaxPayload)

	var seq uint32
	call := func(mt protocol.MsgType, body any, want protocol.MsgType) (*protocol.Frame, error) {
		seq++
		var payload []byte
		var flags uint8
		if body != nil {
			b, _ := json.Marshal(body)
			payload = b
			flags = protocol.FlagJSON
		}
		raw, err := packer.Pack(&protocol.Frame{Version: protocol.CurrentVersion, MsgType: mt, Flags: flags, SeqID: seq, Payload: payload})
		if err != nil {
			return nil, err
		}
		_ = conn.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, err := conn.Write(raw); err != nil {
			return nil, err
		}
		for {
			_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
			resp, err := packer.Unpack(br)
			if err != nil {
				return nil, err
			}
			if resp.MsgType == want {
				return resp, nil
			}
			if resp.MsgType == protocol.MsgError {
				return nil, fmt.Errorf("server error: %s", string(resp.Payload))
			}
		}
	}

	adminName := fmt.Sprintf("benchadm_%d", time.Now().UnixNano()%100000)
	if _, err := call(protocol.MsgRegisterReq, game.AuthReq{Username: adminName, Password: "bench123"}, protocol.MsgRegisterResp); err != nil {
		return nil, err
	}

	roomIDs := make([]uint64, 0, roomCount)
	for i := 0; i < roomCount; i++ {
		resp, err := call(protocol.MsgCreateRoomReq, game.CreateRoomReq{
			Name:       fmt.Sprintf("BenchRoom-%02d", i+1),
			MaxPlayers: botsPerRoom + 4,
		}, protocol.MsgCreateRoomRsp)
		if err != nil {
			return nil, err
		}
		var sum game.RoomSummary
		if err := json.Unmarshal(resp.Payload, &sum); err != nil {
			return nil, err
		}
		roomIDs = append(roomIDs, sum.RoomID)
	}
	return roomIDs, nil
}

func runBenchBot(
	addr string,
	roomID uint64,
	botID int,
	isLeader bool,
	inputHz int,
	stopCh <-chan struct{},
	connected, connErrors, framesSent, framesRecv, snapshotsRecv *atomic.Int64,
	rttMu *sync.Mutex,
	rtts *[]time.Duration,
) {
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		connErrors.Add(1)
		return
	}
	defer conn.Close()
	connected.Add(1)

	br := bufio.NewReaderSize(conn, 8192)
	packer := protocol.NewBinaryPacker(protocol.DefaultMaxPayload)
	var seq uint32
	var writeMu sync.Mutex

	sendFrame := func(mt protocol.MsgType, body any) (uint32, error) {
		writeMu.Lock()
		defer writeMu.Unlock()
		seq++
		cur := seq
		var payload []byte
		var flags uint8
		if body != nil {
			b, _ := json.Marshal(body)
			payload = b
			flags = protocol.FlagJSON
		}
		raw, err := packer.Pack(&protocol.Frame{
			Version: protocol.CurrentVersion,
			MsgType: mt,
			Flags:   flags,
			SeqID:   cur,
			Payload: payload,
		})
		if err != nil {
			return 0, err
		}
		_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
		if _, err := conn.Write(raw); err != nil {
			return 0, err
		}
		framesSent.Add(1)
		return cur, nil
	}

	// 记录 Ping 发送时间以测量端到端 RTT
	var pingMu sync.Mutex
	pingSent := make(map[uint32]time.Time)

	// 注册并加入房间
	name := fmt.Sprintf("b%d_%d", time.Now().UnixNano()%10000, botID)
	if _, err := sendFrame(protocol.MsgRegisterReq, game.AuthReq{Username: name, Password: "pw1234"}); err != nil {
		connErrors.Add(1)
		return
	}

	readDone := make(chan struct{})
	joinedCh := make(chan struct{}, 1)
	go func() {
		defer close(readDone)
		for {
			_ = conn.SetReadDeadline(time.Now().Add(3 * time.Second))
			f, err := packer.Unpack(br)
			if err != nil {
				return
			}
			framesRecv.Add(1)
			switch f.MsgType {
			case protocol.MsgRegisterResp:
				_, _ = sendFrame(protocol.MsgJoinRoomReq, game.RoomIDReq{RoomID: roomID})
			case protocol.MsgJoinRoomResp:
				select {
				case joinedCh <- struct{}{}:
				default:
				}
				if isLeader {
					// 稍等本房其余压测 Bot 进房后再统一开局，打满 20Hz 全房广播
					go func() {
						time.Sleep(250 * time.Millisecond)
						_, _ = sendFrame(protocol.MsgStartMatchReq, nil)
					}()
				}
			case protocol.MsgWorldSnapshot:
				snapshotsRecv.Add(1)
			case protocol.MsgDraftOffer:
				_, _ = sendFrame(protocol.MsgDraftPick, game.DraftPickMsg{Choice: botID % 3})
			case protocol.MsgPong:
				pingMu.Lock()
				if t0, ok := pingSent[f.SeqID]; ok {
					d := time.Since(t0)
					delete(pingSent, f.SeqID)
					pingMu.Unlock()
					rttMu.Lock()
					*rtts = append(*rtts, d)
					rttMu.Unlock()
				} else {
					pingMu.Unlock()
				}
			}
		}
	}()

	select {
	case <-joinedCh:
	case <-stopCh:
		_ = conn.Close()
		<-readDone
		return
	case <-readDone:
		return
	}

	if inputHz <= 0 {
		inputHz = 10
	}
	inTicker := time.NewTicker(time.Second / time.Duration(inputHz))
	pingTicker := time.NewTicker(1 * time.Second)
	defer inTicker.Stop()
	defer pingTicker.Stop()

	step := 0
	for {
		select {
		case <-stopCh:
			_ = conn.Close()
			<-readDone
			return
		case <-readDone:
			return
		case <-inTicker.C:
			step++
			ang := float64(step+botID) * 0.35
			act := ""
			if step%15 == 0 {
				act = "attack"
			} else if step%25 == 0 {
				act = "skill"
			}
			_, err := sendFrame(protocol.MsgInput, game.InputMsg{
				DX:     float32(math.Cos(ang)),
				DY:     float32(math.Sin(ang)),
				Action: act,
			})
			if err != nil {
				_ = conn.Close()
				<-readDone
				return
			}
		case <-pingTicker.C:
			now := time.Now()
			id, err := sendFrame(protocol.MsgPing, nil)
			if err == nil {
				pingMu.Lock()
				pingSent[id] = now
				pingMu.Unlock()
			}
		}
	}
}
