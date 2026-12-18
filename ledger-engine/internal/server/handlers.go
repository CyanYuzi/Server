package server

import (
	"fmt"
	"time"

	"ledger-engine/internal/protocol"
	"ledger-engine/internal/scheduler"
)

// dispatch 将客户端解析后的请求路由到对应业务处理器。
// 注意：所有账务写操作（存款、取款、转账、发工资、算利息）均不直接在 TCP 连接协程里执行，
// 而是统一投递到后台 Scheduler 的多 Worker 协程池中并发调度。
func (s *Server) dispatch(req protocol.Request) protocol.Response {
	switch req.Op {
	case "balance":
		return s.handleBalance(req)
	case "deposit":
		return s.handleDeposit(req)
	case "withdraw":
		return s.handleWithdraw(req)
	case "transfer":
		return s.handleTransfer(req)
	case "batch_payroll":
		return s.handleBatchPayroll(req)
	case "batch_interest":
		return s.handleBatchInterest(req)
	case "batch_progress":
		return s.handleBatchProgress(req)
	case "stats":
		return s.handleStats()
	case "logs":
		return s.handleLogs()
	default:
		return protocol.Response{OK: false, Error: "unknown op: " + req.Op}
	}
}

func (s *Server) handleBalance(req protocol.Request) protocol.Response {
	bal, err := s.store.GetBalance(req.AccountID)
	if err != nil {
		return protocol.Response{OK: false, Error: err.Error()}
	}
	return protocol.Response{OK: true, Balance: bal}
}

func (s *Server) handleDeposit(req protocol.Request) protocol.Response {
	var newBal int64
	desc := fmt.Sprintf("存款 账户=%d 金额=%s元", req.AccountID, protocol.FormatYuan(req.Amount))
	taskID, err := s.sched.ExecuteRealtime(desc, func() error {
		var opErr error
		newBal, opErr = s.store.Deposit(req.AccountID, req.Amount)
		return opErr
	})
	if err != nil {
		return protocol.Response{OK: false, TaskID: taskID, Error: err.Error()}
	}
	return protocol.Response{OK: true, TaskID: taskID, Balance: newBal}
}

func (s *Server) handleWithdraw(req protocol.Request) protocol.Response {
	var newBal int64
	desc := fmt.Sprintf("取款 账户=%d 金额=%s元", req.AccountID, protocol.FormatYuan(req.Amount))
	taskID, err := s.sched.ExecuteRealtime(desc, func() error {
		var opErr error
		newBal, opErr = s.store.Withdraw(req.AccountID, req.Amount)
		return opErr
	})
	if err != nil {
		return protocol.Response{OK: false, TaskID: taskID, Error: err.Error()}
	}
	return protocol.Response{OK: true, TaskID: taskID, Balance: newBal}
}

func (s *Server) handleTransfer(req protocol.Request) protocol.Response {
	var fromBal, toBal int64
	desc := fmt.Sprintf("转账 %d->%d 金额=%s元", req.FromID, req.ToID, protocol.FormatYuan(req.Amount))
	taskID, err := s.sched.ExecuteRealtime(desc, func() error {
		var opErr error
		fromBal, toBal, opErr = s.store.TransferWithBalances(req.FromID, req.ToID, req.Amount)
		return opErr
	})
	if err != nil {
		return protocol.Response{OK: false, TaskID: taskID, Error: err.Error()}
	}
	return protocol.Response{
		OK:          true,
		TaskID:      taskID,
		FromBalance: fromBal,
		ToBalance:   toBal,
	}
}

func (s *Server) handleBatchPayroll(req protocol.Request) protocol.Response {
	if req.Count <= 0 || req.Amount <= 0 {
		return protocol.Response{OK: false, Error: "count and amount must be positive"}
	}
	ids := s.store.SampleIDs(req.Count)
	delay := s.batchDelay
	desc := fmt.Sprintf("批量发放工资 (%d人, 每人%s元)", len(ids), protocol.FormatYuan(req.Amount))

	job, err := s.sched.SubmitBatch(desc, ids, func(id uint32) error {
		if delay > 0 {
			time.Sleep(delay)
		}
		_, opErr := s.store.Deposit(id, req.Amount)
		return opErr
	})
	if err != nil {
		return protocol.Response{OK: false, Error: err.Error()}
	}
	s.trackBatchJob(job)
	return protocol.Response{OK: true, TaskID: job.ID, Total: len(ids)}
}

func (s *Server) handleBatchInterest(req protocol.Request) protocol.Response {
	if req.Count <= 0 || req.RateBps <= 0 {
		return protocol.Response{OK: false, Error: "count and rate_bps must be positive"}
	}
	ids := s.store.SampleIDs(req.Count)
	delay := s.batchDelay
	desc := fmt.Sprintf("批量计算利息 (%d人, 利率%.2f%%)", len(ids), float64(req.RateBps)/100.0)

	job, err := s.sched.SubmitBatch(desc, ids, func(id uint32) error {
		if delay > 0 {
			time.Sleep(delay)
		}
		_, _, opErr := s.store.ApplyInterest(id, req.RateBps)
		return opErr
	})
	if err != nil {
		return protocol.Response{OK: false, Error: err.Error()}
	}
	s.trackBatchJob(job)
	return protocol.Response{OK: true, TaskID: job.ID, Total: len(ids)}
}

func (s *Server) handleBatchProgress(req protocol.Request) protocol.Response {
	s.jobsMu.RLock()
	job, ok := s.jobs[req.TaskID]
	s.jobsMu.RUnlock()
	if !ok {
		return protocol.Response{OK: false, Error: "batch job not found: " + req.TaskID}
	}
	comp, total, finished := job.Progress()
	var failed int
	if finished {
		failed = job.Wait()
	}
	return protocol.Response{
		OK:        true,
		TaskID:    job.ID,
		Completed: comp,
		Total:     total,
		Finished:  finished,
		Failed:    failed,
	}
}

func (s *Server) handleStats() protocol.Response {
	st := s.sched.Stats()
	cnt, total := s.store.TotalBalance()
	return protocol.Response{
		OK:           true,
		AccountCount: cnt,
		TotalBalance: total,
		Stats:        &st,
	}
}

func (s *Server) handleLogs() protocol.Response {
	return protocol.Response{
		OK:   true,
		Logs: s.sched.RecentLogs(),
	}
}

func (s *Server) trackBatchJob(job *scheduler.BatchJob) {
	s.jobsMu.Lock()
	s.jobs[job.ID] = job
	s.jobsMu.Unlock()
}
