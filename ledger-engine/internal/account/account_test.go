package account

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"
)

// TestBasicAccountOps 验证单线程下的开户、存款、取款与边界错误拦截。
func TestBasicAccountOps(t *testing.T) {
	store := NewStore()

	// 1. 开户：初始 100.00 元（10000 分）
	if _, err := store.CreateAccount(1001, 10000); err != nil {
		t.Fatalf("CreateAccount failed: %v", err)
	}
	// 重复开户应报错
	if _, err := store.CreateAccount(1001, 0); !errors.Is(err, ErrAccountExists) {
		t.Fatalf("expected ErrAccountExists, got %v", err)
	}

	// 2. 存款 50.00 元 -> 预期 15000 分
	bal, err := store.Deposit(1001, 5000)
	if err != nil || bal != 15000 {
		t.Fatalf("Deposit expected 15000, got bal=%d, err=%v", bal, err)
	}

	// 3. 取款 60.00 元 -> 预期 9000 分
	bal, err = store.Withdraw(1001, 6000)
	if err != nil || bal != 9000 {
		t.Fatalf("Withdraw expected 9000, got bal=%d, err=%v", bal, err)
	}

	// 4. 超额取款 100.00 元 -> 预期拦截且余额保持 9000 分不变
	if _, err := store.Withdraw(1001, 10000); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}
	if got, _ := store.GetBalance(1001); got != 9000 {
		t.Fatalf("balance should remain 9000, got %d", got)
	}
}

// TestConcurrentDepositAndWithdraw 压测同一热点账户的高并发存取款与防超扣能力。
// 配合 `go test -race` 运行，检验是否存在任何数据竞态或丢钱/透支现象。
func TestConcurrentDepositAndWithdraw(t *testing.T) {
	store := NewStore()
	const hotAccountID uint32 = 8888
	const initialBalance int64 = 100_000 // 初始 1000.00 元

	if _, err := store.CreateAccount(hotAccountID, initialBalance); err != nil {
		t.Fatalf("CreateAccount failed: %v", err)
	}

	const workers = 100
	const opsPerWorker = 200
	const unitAmount int64 = 100 // 每次操作 1.00 元

	var wg sync.WaitGroup
	var successWithdraws atomic.Int64 // 统计成功扣款的次数，用于最终对账

	// 启动 100 个存款协程 + 100 个取款协程，同时轰击同一个账户
	wg.Add(workers * 2)

	for i := 0; i < workers; i++ {
		go func() {
			defer wg.Done()
			for j := 0; j < opsPerWorker; j++ {
				if _, err := store.Deposit(hotAccountID, unitAmount); err != nil {
					t.Errorf("unexpected deposit error: %v", err)
				}
			}
		}()

		go func() {
			defer wg.Done()
			for j := 0; j < opsPerWorker; j++ {
				_, err := store.Withdraw(hotAccountID, unitAmount)
				if err == nil {
					successWithdraws.Add(1)
				} else if !errors.Is(err, ErrInsufficientFunds) {
					t.Errorf("unexpected withdraw error: %v", err)
				}
			}
		}()
	}

	wg.Wait()

	// 严格资金守恒对账：最终余额 == 初始余额 + 总存款额 - 成功取款总额
	totalDeposited := int64(workers*opsPerWorker) * unitAmount
	totalWithdrawn := successWithdraws.Load() * unitAmount
	expectedBalance := initialBalance + totalDeposited - totalWithdrawn

	actualBalance, err := store.GetBalance(hotAccountID)
	if err != nil {
		t.Fatalf("GetBalance failed: %v", err)
	}
	if actualBalance < 0 {
		t.Fatalf("account overdrawn! balance=%d", actualBalance)
	}
	if actualBalance != expectedBalance {
		t.Fatalf("money mismatch! expected=%d, actual=%d", expectedBalance, actualBalance)
	}
}

// TestConcurrentShardMapReadWrite 验证高并发边新开户（写 map）边查余额（读 map）不会触发 map 崩溃。
func TestConcurrentShardMapReadWrite(t *testing.T) {
	store := NewStore()
	const goroutines = 64
	const accountsPerGoroutine = 500

	var wg sync.WaitGroup
	wg.Add(goroutines)

	for g := 0; g < goroutines; g++ {
		g := g
		go func() {
			defer wg.Done()
			for i := 0; i < accountsPerGoroutine; i++ {
				// 故意让不同协程交叉访问重叠的账户 ID，触发 GetOrCreate 的快慢路径与双重检查
				id := uint32((g*13 + i) % 2000)
				acc := store.GetOrCreate(id)
				if _, err := acc.Deposit(10); err != nil {
					t.Errorf("deposit failed: %v", err)
				}
				_ = acc.Balance()
			}
		}()
	}

	wg.Wait()

	// 所有 64 * 500 次存款每次存 10 分，全库总金额必须严格等于 320,000 分
	var total int64
	for id := uint32(0); id < 2000; id++ {
		if bal, err := store.GetBalance(id); err == nil {
			total += bal
		}
	}
	expectedTotal := int64(goroutines * accountsPerGoroutine * 10)
	if total != expectedTotal {
		t.Fatalf("shard total balance mismatch: expected=%d, actual=%d", expectedTotal, total)
	}
}

// TestTransferBasic 验证模块 1.2 转账的基础逻辑与边界拦截。
func TestTransferBasic(t *testing.T) {
	store := NewStore()
	_, _ = store.CreateAccount(1001, 10000) // 100.00 元
	_, _ = store.CreateAccount(1002, 5000)  // 50.00 元

	// 1. 正常转账：1001 -> 1002 转 30.00 元
	if err := store.Transfer(1001, 1002, 3000); err != nil {
		t.Fatalf("Transfer failed: %v", err)
	}
	if b1, _ := store.GetBalance(1001); b1 != 7000 {
		t.Fatalf("expected 1001 balance=7000, got %d", b1)
	}
	if b2, _ := store.GetBalance(1002); b2 != 8000 {
		t.Fatalf("expected 1002 balance=8000, got %d", b2)
	}

	// 2. 反向转账（测试 toID < fromID 时的加锁分支）：1002 -> 1001 转 20.00 元
	if err := store.Transfer(1002, 1001, 2000); err != nil {
		t.Fatalf("Reverse Transfer failed: %v", err)
	}

	// 3. 边界错误拦截
	if err := store.Transfer(1001, 1001, 100); !errors.Is(err, ErrSameAccount) {
		t.Fatalf("expected ErrSameAccount, got %v", err)
	}
	if err := store.Transfer(1001, 1002, 0); !errors.Is(err, ErrInvalidAmount) {
		t.Fatalf("expected ErrInvalidAmount, got %v", err)
	}
	if err := store.Transfer(1001, 1002, 999999); !errors.Is(err, ErrInsufficientFunds) {
		t.Fatalf("expected ErrInsufficientFunds, got %v", err)
	}
	if err := store.Transfer(1001, 9999, 100); !errors.Is(err, ErrAccountNotFound) {
		t.Fatalf("expected ErrAccountNotFound, got %v", err)
	}
}

// TestConcurrentCrossTransferNoDeadlock 模块 1.2 终极考验：
// 100 个协程在 10 个账户之间疯狂双向对转（1<->2, 2<->3 ... 10<->1），检验：
// 1) 绝不死锁；2) 绝不超扣；3) 全银行总金额严格守恒！
func TestConcurrentCrossTransferNoDeadlock(t *testing.T) {
	store := NewStore()
	const accountNum = 10
	const initBalance int64 = 100_000 // 每个账户初始 1000.00 元

	for id := uint32(1); id <= accountNum; id++ {
		if _, err := store.CreateAccount(id, initBalance); err != nil {
			t.Fatalf("CreateAccount failed: %v", err)
		}
	}

	const workers = 100
	const transfersPerWorker = 500
	var wg sync.WaitGroup
	wg.Add(workers)

	for w := 0; w < workers; w++ {
		w := w
		go func() {
			defer wg.Done()
			for i := 0; i < transfersPerWorker; i++ {
				fromID := uint32((w+i)%accountNum) + 1
				toID := uint32((w+i+1)%accountNum) + 1
				// 奇数号协程反向转（toID -> fromID），制造最激烈的双向死锁对撞条件！
				if w%2 == 1 {
					fromID, toID = toID, fromID
				}
				err := store.Transfer(fromID, toID, 137) // 故意用非整百金额 1.37 元检测丢分少分
				if err != nil && !errors.Is(err, ErrInsufficientFunds) {
					t.Errorf("unexpected transfer error: %v", err)
					return
				}
			}
		}()
	}

	wg.Wait()

	// 核对全行总资产：无论中间转了多少万次，10 个账户加起来必须一分不差等于 1,000,000 分！
	var totalBalance int64
	for id := uint32(1); id <= accountNum; id++ {
		bal, err := store.GetBalance(id)
		if err != nil {
			t.Fatalf("GetBalance(%d) failed: %v", id, err)
		}
		if bal < 0 {
			t.Fatalf("account %d overdrawn: %d", id, bal)
		}
		totalBalance += bal
	}

	expectedTotal := int64(accountNum) * initBalance
	if totalBalance != expectedTotal {
		t.Fatalf("money conservation violated! expected=%d, got=%d", expectedTotal, totalBalance)
	}
}

// TestApplyInterest 验证按万分比利率原子计息。
func TestApplyInterest(t *testing.T) {
	store := NewStore()
	_, _ = store.CreateAccount(2001, 100_000) // 1000.00 元

	// 利率 250 bps (2.50%) -> 利息应为 25.00 元 (2500 分)，新余额 1025.00 元 (102500 分)
	interest, newBal, err := store.ApplyInterest(2001, 250)
	if err != nil {
		t.Fatalf("ApplyInterest failed: %v", err)
	}
	if interest != 2500 || newBal != 102_500 {
		t.Fatalf("expected interest=2500 newBal=102500, got interest=%d newBal=%d", interest, newBal)
	}
}

// TestSampleIDsAndTotalBalance 验证批量提取账户 ID、返回余额转账与全库资金统计。
func TestSampleIDsAndTotalBalance(t *testing.T) {
	store := NewStore()
	_, _ = store.CreateAccount(30, 3000)
	_, _ = store.CreateAccount(10, 1000)
	_, _ = store.CreateAccount(20, 2000)

	ids := store.SampleIDs(2)
	if len(ids) != 2 || ids[0] != 10 || ids[1] != 20 {
		t.Fatalf("unexpected SampleIDs(2): %v", ids)
	}

	fromBal, toBal, err := store.TransferWithBalances(30, 10, 500)
	if err != nil || fromBal != 2500 || toBal != 1500 {
		t.Fatalf("unexpected TransferWithBalances: from=%d to=%d err=%v", fromBal, toBal, err)
	}

	cnt, total := store.TotalBalance()
	if cnt != 3 || total != 6000 {
		t.Fatalf("expected count=3 total=6000, got count=%d total=%d", cnt, total)
	}
}


