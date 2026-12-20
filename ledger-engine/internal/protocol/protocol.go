package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"

	"ledger-engine/internal/scheduler"
)

// Request 表示客户端发往服务端的一条行分隔 JSON 请求（以 '\n' 结尾）。
type Request struct {
	Op        string `json:"op"`
	AccountID uint32 `json:"account_id,omitempty"`
	FromID    uint32 `json:"from_id,omitempty"`
	ToID      uint32 `json:"to_id,omitempty"`
	Amount    int64  `json:"amount,omitempty"`     // 单位：分
	Count     int    `json:"count,omitempty"`      // 批处理账户数量
	VaryByID  bool   `json:"vary_by_id,omitempty"` // 批量发工资时是否按账户差异化发放
	RateBps   int64  `json:"rate_bps,omitempty"`   // 利率（万分比基点，如 250 = 2.50%）
	TaskID    string `json:"task_id,omitempty"`    // 批处理任务编号（如 B0001）
}

// BatchJobSummary 汇总单个批处理任务的实时进度（供监控台与前端进度条展示）。
type BatchJobSummary struct {
	TaskID    string `json:"task_id"`
	Desc      string `json:"desc"`
	Completed int    `json:"completed"`
	Total     int    `json:"total"`
	Finished  bool   `json:"finished"`
	Failed    int    `json:"failed"`
}

// Response 表示服务端返回给客户端的一条行分隔 JSON 响应（以 '\n' 结尾）。
type Response struct {
	OK           bool             `json:"ok"`
	Error        string           `json:"error,omitempty"`
	TaskID       string           `json:"task_id,omitempty"`
	Balance      int64            `json:"balance,omitempty"`
	FromBalance  int64            `json:"from_balance,omitempty"`
	ToBalance    int64            `json:"to_balance,omitempty"`
	Completed    int              `json:"completed,omitempty"`
	Total        int              `json:"total,omitempty"`
	Finished     bool             `json:"finished,omitempty"`
	Failed       int              `json:"failed,omitempty"`
	AccountCount int               `json:"account_count,omitempty"`
	TotalBalance int64             `json:"total_balance,omitempty"`
	Stats        *scheduler.Stats  `json:"stats,omitempty"`
	RecentJobs   []BatchJobSummary `json:"recent_jobs,omitempty"`
	Logs         []string          `json:"logs,omitempty"`
}

// WriteJSONLine 将任意结构体编码为单行 JSON 并附带换行符写入连接（按 '\n' 定界防粘包）。
func WriteJSONLine(w io.Writer, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	data = append(data, '\n')
	_, err = w.Write(data)
	return err
}

// FormatYuan 将“分”格式化为保留两位小数的“元”字符串，如 1250000 -> "12500.00"。
func FormatYuan(cents int64) string {
	sign := ""
	if cents < 0 {
		sign = "-"
		cents = -cents
	}
	return fmt.Sprintf("%s%d.%02d", sign, cents/100, cents%100)
}

// ParseYuanToCents 将用户输入的“元”字符串（如 "500" 或 "12.35"）精确解析为整数“分”，避免 float64 误差。
func ParseYuanToCents(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" || strings.HasPrefix(s, "-") {
		return 0, errors.New("金额必须为正数")
	}
	parts := strings.Split(s, ".")
	if len(parts) > 2 {
		return 0, errors.New("金额格式错误")
	}
	yuan, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || yuan < 0 {
		return 0, errors.New("金额格式错误")
	}
	var cents int64
	if len(parts) == 2 {
		frac := parts[1]
		if len(frac) == 0 || len(frac) > 2 {
			return 0, errors.New("金额最多保留两位小数")
		}
		if len(frac) == 1 {
			frac += "0"
		}
		cents, err = strconv.ParseInt(frac, 10, 64)
		if err != nil || cents < 0 {
			return 0, errors.New("金额小数部分格式错误")
		}
	}
	total := yuan*100 + cents
	if total <= 0 {
		return 0, errors.New("金额必须大于 0")
	}
	return total, nil
}
