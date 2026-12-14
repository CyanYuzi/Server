package scheduler

import (
	"errors"
	"sync/atomic"
)

var (
	ErrQueueFull       = errors.New("scheduler: task queue is full")
	ErrSchedulerClosed = errors.New("scheduler: scheduler is closed")
)

// Config 定义双队列优先级调度器的运行参数。
type Config struct {
	WorkerCount       int // 后台工作协程（Worker）数量
	RealtimeQueueSize int // 高优实时队列最大容量（有界防 OOM）
	BatchQueueSize    int // 低优批处理队列最大在途任务数（有界防 OOM）
	BatchChunkSize    int // 微批次切片大小（每次最多处理多少个账户就抬头看一眼实时队列）
	MaxRealtimeStreak int // 老化配额：连续处理多少个实时任务后，保底穿插执行 1 片批处理（防饥饿）
}

// DefaultConfig 返回推荐的默认配置。
func DefaultConfig() Config {
	return Config{
		WorkerCount:       4,
		RealtimeQueueSize: 1024,
		BatchQueueSize:    64,
		BatchChunkSize:    200,
		MaxRealtimeStreak: 8,
	}
}

func (c Config) withDefaults() Config {
	def := DefaultConfig()
	if c.WorkerCount <= 0 {
		c.WorkerCount = def.WorkerCount
	}
	if c.RealtimeQueueSize <= 0 {
		c.RealtimeQueueSize = def.RealtimeQueueSize
	}
	if c.BatchQueueSize <= 0 {
		c.BatchQueueSize = def.BatchQueueSize
	}
	if c.BatchChunkSize <= 0 {
		c.BatchChunkSize = def.BatchChunkSize
	}
	if c.MaxRealtimeStreak <= 0 {
		c.MaxRealtimeStreak = def.MaxRealtimeStreak
	}
	return c
}

// RealtimeTask 表示高优先级实时业务任务单（存款、取款、转账）。
type RealtimeTask struct {
	ID   string       // 任务编号，如 T0001
	Desc string       // 业务描述
	fn   func() error // 实际执行的账务函数
	done chan error   // 容量为 1 的结果通道（“取餐呼叫器”）
}

// Wait 阻塞等待实时任务执行完成并返回业务错误。
func (t *RealtimeTask) Wait() error {
	return <-t.done
}

// BatchJob 表示低优先级批处理任务单（批量发工资、批量计息）。
// 采用“游标 + 时间片轮转重入队”设计：10,000 个账户在队列中只占 1 个对象，每次推进 1 个微批次。
type BatchJob struct {
	ID         string
	Desc       string
	accountIDs []uint32
	op         func(accountID uint32) error

	cursor    int          // 下一个待处理的切片起始下标（同一时刻仅被单个 Worker 持有）
	completed atomic.Int64 // 已处理完的账户数（供外部界面实时查询进度）
	failCount atomic.Int64 // 单个账户执行失败的计数
	done      chan struct{}
}

// Progress 返回批处理当前进度：(已完成数, 总账户数, 是否全部结束)。
func (b *BatchJob) Progress() (completed int, total int, finished bool) {
	total = len(b.accountIDs)
	comp := int(b.completed.Load())
	select {
	case <-b.done:
		return comp, total, true
	default:
		return comp, total, false
	}
}

// Wait 阻塞等待整个批处理任务的所有微批次执行完毕，返回失败账户数。
func (b *BatchJob) Wait() (failedAccounts int) {
	<-b.done
	return int(b.failCount.Load())
}
