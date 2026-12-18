package account

import (
	"errors"
	"sort"
	"sync"
)

// shardCount 定义分段锁的分片桶数量。
// 选 256（2 的幂）可以用位运算 id & 255 代替取模 id % 256，更快且锁冲突降为原来的 1/256。
const shardCount = 256

var (
	ErrInvalidAmount     = errors.New("account: amount must be positive")
	ErrNegativeInitial   = errors.New("account: initial balance cannot be negative")
	ErrAccountNotFound   = errors.New("account: account not found")
	ErrAccountExists     = errors.New("account: account already exists")
	ErrInsufficientFunds = errors.New("account: insufficient funds")
	ErrSameAccount       = errors.New("account: cannot transfer to the same account")
	ErrInvalidRate       = errors.New("account: interest rate must be positive")
)

// Account 表示单个资金账户。
// balance 字段首字母小写（包外不可见），强制所有读写都必须经过带锁的方法，杜绝裸改余额。
type Account struct {
	ID      uint32
	mu      sync.Mutex
	balance int64
}

// Balance 安全读取当前账户余额。
func (a *Account) Balance() int64 {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.balance
}

// Deposit 向当前账户存入指定金额（单位：分），返回存款后的最新余额。
func (a *Account) Deposit(amount int64) (int64, error) {
	if amount <= 0 {
		return 0, ErrInvalidAmount
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	a.balance += amount
	return a.balance, nil
}

// Withdraw 从当前账户取出指定金额（单位：分），返回取款后的最新余额。
// “检查余额 + 扣减余额”被同一把互斥锁包裹，防止高并发超扣透支。
func (a *Account) Withdraw(amount int64) (int64, error) {
	if amount <= 0 {
		return 0, ErrInvalidAmount
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	if a.balance < amount {
		return a.balance, ErrInsufficientFunds
	}
	a.balance -= amount
	return a.balance, nil
}

// ApplyInterest 按万分比基点（rateBps，如 250 代表 2.50%）原子计算并发放利息。
// 返回本次发放的利息（分）与更新后的余额（分）。
func (a *Account) ApplyInterest(rateBps int64) (int64, int64, error) {
	if rateBps <= 0 {
		return 0, 0, ErrInvalidRate
	}

	a.mu.Lock()
	defer a.mu.Unlock()

	interest := (a.balance * rateBps) / 10000
	a.balance += interest
	return interest, a.balance, nil
}

// accountShard 是单个分片桶，拥有独立的读写锁和 map。
type accountShard struct {
	mu       sync.RWMutex
	accounts map[uint32]*Account
}

// Store 管理全量内存账户，采用“256 分片读写锁 + 账户独立互斥锁”双层细粒度锁设计。
type Store struct {
	shards [shardCount]accountShard
}

// NewStore 初始化包含 256 个分片桶的账户存储。
func NewStore() *Store {
	s := &Store{}
	for i := 0; i < shardCount; i++ {
		s.shards[i].accounts = make(map[uint32]*Account)
	}
	return s
}

// getShard 根据账户 ID 定位所属分片桶。
// 因为 shardCount = 256 = 2^8，id & (shardCount - 1) 等价于 id % 256。
func (s *Store) getShard(id uint32) *accountShard {
	return &s.shards[id&(shardCount-1)]
}

// CreateAccount 显式创建新账户并设置初始余额。若账户已存在则返回 ErrAccountExists。
func (s *Store) CreateAccount(id uint32, initialBalance int64) (*Account, error) {
	if initialBalance < 0 {
		return nil, ErrNegativeInitial
	}

	shard := s.getShard(id)
	shard.mu.Lock()
	defer shard.mu.Unlock()

	if _, exists := shard.accounts[id]; exists {
		return nil, ErrAccountExists
	}

	acc := &Account{
		ID:      id,
		balance: initialBalance,
	}
	shard.accounts[id] = acc
	return acc, nil
}

// GetOrCreate 获取账户指针；若不存在则自动以 0 余额开户（使用经典的“双重检查锁”优化）。
func (s *Store) GetOrCreate(id uint32) *Account {
	shard := s.getShard(id)

	// 1. 快路径：先加读锁查找（绝大多数请求走这里，多协程可并发读）
	shard.mu.RLock()
	acc, ok := shard.accounts[id]
	shard.mu.RUnlock()
	if ok {
		return acc
	}

	// 2. 慢路径：没找到，升级为写锁准备开户
	shard.mu.Lock()
	defer shard.mu.Unlock()

	// 双重检查（Double-Check）：防止在刚松开读锁、还没抢到写锁的空隙里，别的协程已经创建了该账户
	if acc, ok = shard.accounts[id]; ok {
		return acc
	}

	acc = &Account{ID: id}
	shard.accounts[id] = acc
	return acc
}

// Get 查询已存在的账户指针。只加分片读锁，拿到指针后立即释放分片锁。
func (s *Store) Get(id uint32) (*Account, error) {
	shard := s.getShard(id)
	shard.mu.RLock()
	acc, ok := shard.accounts[id]
	shard.mu.RUnlock()

	if !ok {
		return nil, ErrAccountNotFound
	}
	return acc, nil
}

// GetBalance 查询指定账户余额。
func (s *Store) GetBalance(id uint32) (int64, error) {
	acc, err := s.Get(id)
	if err != nil {
		return 0, err
	}
	return acc.Balance(), nil
}

// Deposit 对已存在账户执行存款。
// 注意锁的作用域：getShard 的读锁在 s.Get() 返回时就已经释放了，接下来只锁该账户自身。
func (s *Store) Deposit(id uint32, amount int64) (int64, error) {
	acc, err := s.Get(id)
	if err != nil {
		return 0, err
	}
	return acc.Deposit(amount)
}

// Withdraw 对已存在账户执行取款。
func (s *Store) Withdraw(id uint32, amount int64) (int64, error) {
	acc, err := s.Get(id)
	if err != nil {
		return 0, err
	}
	return acc.Withdraw(amount)
}

// Transfer 将 amount（单位：分）从 fromID 原子转账到 toID。
func (s *Store) Transfer(fromID, toID uint32, amount int64) error {
	_, _, err := s.TransferWithBalances(fromID, toID, amount)
	return err
}

// TransferWithBalances 原子执行跨账户转账，并在同一临界区内返回转账后双方的最新余额。
func (s *Store) TransferWithBalances(fromID, toID uint32, amount int64) (fromBal int64, toBal int64, err error) {
	if amount <= 0 {
		return 0, 0, ErrInvalidAmount
	}
	if fromID == toID {
		return 0, 0, ErrSameAccount
	}

	fromAcc, err := s.Get(fromID)
	if err != nil {
		return 0, 0, err
	}
	toAcc, err := s.Get(toID)
	if err != nil {
		return 0, 0, err
	}

	if fromID < toID {
		fromAcc.mu.Lock()
		toAcc.mu.Lock()
	} else {
		toAcc.mu.Lock()
		fromAcc.mu.Lock()
	}
	defer fromAcc.mu.Unlock()
	defer toAcc.mu.Unlock()

	if fromAcc.balance < amount {
		return fromAcc.balance, toAcc.balance, ErrInsufficientFunds
	}
	fromAcc.balance -= amount
	toAcc.balance += amount
	return fromAcc.balance, toAcc.balance, nil
}

// SampleIDs 返回最多 n 个已存在的账户 ID（按升序排列，便于批处理发工资/计息稳定复现）。
// 若 n <= 0 或超过现有账户总数，则返回全部账户 ID。
func (s *Store) SampleIDs(n int) []uint32 {
	var ids []uint32
	for i := 0; i < shardCount; i++ {
		shard := &s.shards[i]
		shard.mu.RLock()
		for id := range shard.accounts {
			ids = append(ids, id)
		}
		shard.mu.RUnlock()
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if n > 0 && len(ids) > n {
		return ids[:n]
	}
	return ids
}

// TotalBalance 统计当前全库账户总数与总余额（用于状态监控与压测结束后的资金守恒对账）。
func (s *Store) TotalBalance() (count int, total int64) {
	for i := 0; i < shardCount; i++ {
		shard := &s.shards[i]
		shard.mu.RLock()
		for _, acc := range shard.accounts {
			count++
			total += acc.Balance()
		}
		shard.mu.RUnlock()
	}
	return count, total
}

// ApplyInterest 对指定账户按万分比利率（rateBps）原子计息并入账。
func (s *Store) ApplyInterest(id uint32, rateBps int64) (int64, int64, error) {
	acc, err := s.Get(id)
	if err != nil {
		return 0, 0, err
	}
	return acc.ApplyInterest(rateBps)
}
