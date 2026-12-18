package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"ledger-engine/internal/config"
	"ledger-engine/internal/protocol"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9090", "服务端 TCP 地址")
	flag.Parse()

	wm := config.LoadWatermark("configs/watermark.local.json")

	conn, err := net.DialTimeout("tcp", *addr, 3*time.Second)
	if err != nil {
		fmt.Printf("[错误] 连接服务端 %s 失败: %v\n", *addr, err)
		fmt.Println("提示：请先在另一个终端运行 `go run ./cmd/server` 启动服务端。")
		os.Exit(1)
	}
	defer conn.Close()

	srvScanner := bufio.NewScanner(conn)
	// 放宽单行缓冲至 1MB，避免监控日志较多时响应被截断
	srvScanner.Buffer(make([]byte, 64*1024), 1024*1024)
	stdin := bufio.NewScanner(os.Stdin)

	call := func(req protocol.Request) (protocol.Response, error) {
		if err := protocol.WriteJSONLine(conn, req); err != nil {
			return protocol.Response{}, err
		}
		if !srvScanner.Scan() {
			if err := srvScanner.Err(); err != nil {
				return protocol.Response{}, err
			}
			return protocol.Response{}, fmt.Errorf("与服务端连接已断开")
		}
		var resp protocol.Response
		if err := json.Unmarshal(srvScanner.Bytes(), &resp); err != nil {
			return protocol.Response{}, err
		}
		return resp, nil
	}

	readInput := func(prompt string) string {
		fmt.Print(prompt)
		if !stdin.Scan() {
			return ""
		}
		return strings.TrimSpace(stdin.Text())
	}

	fmt.Println("=======================================================")
	fmt.Println("        BANK ACCOUNT SYSTEM - 银行记账系统客户端")
	fmt.Println("  ", wm.BannerLine())
	fmt.Printf("   已连接服务端: %s\n", *addr)
	fmt.Println("=======================================================")

	for {
		fmt.Println("\n----------------------------------------")
		fmt.Println("请选择业务操作：")
		fmt.Println("  1. 账户存款")
		fmt.Println("  2. 账户取款")
		fmt.Println("  3. 账户转账")
		fmt.Println("  4. 批量发放工资")
		fmt.Println("  5. 批量计算利息")
		fmt.Println("  6. 查询账户余额")
		fmt.Println("  7. 查看系统运行状态")
		fmt.Println("  8. 查看调度抢占日志")
		fmt.Println("  0. 退出系统")
		fmt.Println("----------------------------------------")

		choice := readInput("请输入操作编号：")
		switch choice {
		case "0", "":
			fmt.Println("[系统] 已退出客户端。")
			return

		case "1": // 存款
			id, err := parseAccountID(readInput("请输入账户ID："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			cents, err := protocol.ParseYuanToCents(readInput("请输入存款金额（元）："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			fmt.Println("[系统] 存款请求已提交...")
			resp, err := call(protocol.Request{Op: "deposit", AccountID: id, Amount: cents})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			if !resp.OK {
				fmt.Printf("[系统] 存款失败（任务 %s）：%s\n", resp.TaskID, resp.Error)
				continue
			}
			fmt.Printf("[系统] 任务编号：%s | 存款成功！\n", resp.TaskID)
			fmt.Printf("  账户ID：%d\n  存款金额：%s 元\n  当前余额：%s 元\n",
				id, protocol.FormatYuan(cents), protocol.FormatYuan(resp.Balance))

		case "2": // 取款
			id, err := parseAccountID(readInput("请输入账户ID："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			cents, err := protocol.ParseYuanToCents(readInput("请输入取款金额（元）："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			fmt.Println("[系统] 取款请求已提交...")
			resp, err := call(protocol.Request{Op: "withdraw", AccountID: id, Amount: cents})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			if !resp.OK {
				fmt.Printf("[系统] 取款失败（任务 %s）：%s\n", resp.TaskID, resp.Error)
				continue
			}
			fmt.Printf("[系统] 任务编号：%s | 取款成功！\n", resp.TaskID)
			fmt.Printf("  账户ID：%d\n  取款金额：%s 元\n  当前余额：%s 元\n",
				id, protocol.FormatYuan(cents), protocol.FormatYuan(resp.Balance))

		case "3": // 转账
			fromID, err := parseAccountID(readInput("请输入付款账户ID："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			toID, err := parseAccountID(readInput("请输入收款账户ID："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			cents, err := protocol.ParseYuanToCents(readInput("请输入转账金额（元）："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			fmt.Println("[系统] 转账请求已提交，正在处理...")
			resp, err := call(protocol.Request{Op: "transfer", FromID: fromID, ToID: toID, Amount: cents})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			if !resp.OK {
				fmt.Printf("[系统] 转账失败（任务 %s）：%s\n", resp.TaskID, resp.Error)
				continue
			}
			fmt.Printf("[系统] 任务编号：%s | 转账成功！\n", resp.TaskID)
			fmt.Printf("  付款账户：%d | 最新余额：%s 元\n", fromID, protocol.FormatYuan(resp.FromBalance))
			fmt.Printf("  收款账户：%d | 最新余额：%s 元\n", toID, protocol.FormatYuan(resp.ToBalance))

		case "4": // 批量发工资
			cnt, err := strconv.Atoi(readInput("请输入本次发工资的账户数量（如 10000）："))
			if err != nil || cnt <= 0 {
				fmt.Println("[错误] 账户数量必须为正整数")
				continue
			}
			cents, err := protocol.ParseYuanToCents(readInput("请输入每人发放工资金额（元）："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			resp, err := call(protocol.Request{Op: "batch_payroll", Count: cnt, Amount: cents})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			if !resp.OK {
				fmt.Println("[系统] 提交失败：", resp.Error)
				continue
			}
			fmt.Printf("[系统] 批量发工资任务已提交！任务编号：%s（共 %d 个账户）\n", resp.TaskID, resp.Total)
			pollBatchProgress(call, resp.TaskID)

		case "5": // 批量计算利息
			cnt, err := strconv.Atoi(readInput("请输入计息账户数量（如 10000）："))
			if err != nil || cnt <= 0 {
				fmt.Println("[错误] 账户数量必须为正整数")
				continue
			}
			bps, err := strconv.ParseInt(readInput("请输入利率（万分比基点，如 250 代表 2.50%）："), 10, 64)
			if err != nil || bps <= 0 {
				fmt.Println("[错误] 利率必须为正整数")
				continue
			}
			resp, err := call(protocol.Request{Op: "batch_interest", Count: cnt, RateBps: bps})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			if !resp.OK {
				fmt.Println("[系统] 提交失败：", resp.Error)
				continue
			}
			fmt.Printf("[系统] 批量计息任务已提交！任务编号：%s（共 %d 个账户）\n", resp.TaskID, resp.Total)
			pollBatchProgress(call, resp.TaskID)

		case "6": // 查询余额
			id, err := parseAccountID(readInput("请输入账户ID："))
			if err != nil {
				fmt.Println("[错误]", err)
				continue
			}
			resp, err := call(protocol.Request{Op: "balance", AccountID: id})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			if !resp.OK {
				fmt.Println("[系统] 查询失败：", resp.Error)
				continue
			}
			fmt.Printf("  账户ID：%d | 当前余额：%s 元\n", id, protocol.FormatYuan(resp.Balance))

		case "7": // 查看系统运行状态（加分项 4）
			resp, err := call(protocol.Request{Op: "stats"})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			if !resp.OK || resp.Stats == nil {
				fmt.Println("[系统] 获取状态失败：", resp.Error)
				continue
			}
			st := resp.Stats
			fmt.Println("================ 系统运行状态监控 ================")
			fmt.Println(" ", wm.BannerLine())
			fmt.Printf("  账户总数: %d | 全行总余额: %s 元\n", resp.AccountCount, protocol.FormatYuan(resp.TotalBalance))
			fmt.Printf("  实时队列: %d / %d | 已完成实时任务: %d\n", st.RealtimeQueueLen, st.RealtimeQueueCap, st.CompletedRealtime)
			fmt.Printf("  批量队列: %d / %d | 已完成批量任务: %d\n", st.BatchQueueLen, st.BatchQueueCap, st.CompletedBatch)
			fmt.Println("  工作协程状态：")
			for _, w := range st.Workers {
				fmt.Printf("    Worker #%d | %-8s | 任务: %-6s | %s\n", w.WorkerID, w.State, w.CurrentTaskID, w.Detail)
			}
			fmt.Println("==================================================")

		case "8": // 查看调度抢占日志
			resp, err := call(protocol.Request{Op: "logs"})
			if err != nil {
				fmt.Println("[网络错误]", err)
				return
			}
			fmt.Println("================ 最近调度抢占轨迹 ================")
			if len(resp.Logs) == 0 {
				fmt.Println("  （暂无调度日志）")
			}
			start := 0
			if len(resp.Logs) > 25 {
				start = len(resp.Logs) - 25
			}
			for _, line := range resp.Logs[start:] {
				fmt.Println(" ", line)
			}
			fmt.Println("==================================================")

		default:
			fmt.Println("[提示] 无效的操作编号，请输入 0 ~ 8。")
		}
	}
}

func pollBatchProgress(call func(protocol.Request) (protocol.Response, error), taskID string) {
	lastCompleted := -1
	for {
		prog, err := call(protocol.Request{Op: "batch_progress", TaskID: taskID})
		if err != nil {
			fmt.Println("[网络错误]", err)
			return
		}
		if !prog.OK {
			fmt.Println("[错误]", prog.Error)
			return
		}
		if prog.Completed != lastCompleted {
			fmt.Printf("[批处理 %s] 已完成：%d / %d\n", taskID, prog.Completed, prog.Total)
			lastCompleted = prog.Completed
		}
		if prog.Finished {
			fmt.Printf("[系统] 批处理任务 %s 执行完成！（失败账户数：%d）\n", taskID, prog.Failed)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func parseAccountID(s string) (uint32, error) {
	v, err := strconv.ParseUint(s, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("账户ID格式无效: %q", s)
	}
	return uint32(v), nil
}
