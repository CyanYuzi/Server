package storage

import "math"

// BloomFilter 是零指针位图布隆过滤器（全 []uint64 值类型，Go GC 扫描开销为 0）。
// 用于在读取磁盘页前 O(1) 快速拦截不存在的账户 ID，实现零磁盘 I/O 的纳秒级否定判断。
type BloomFilter struct {
	bits []uint64
	m    uint64 // 总 bit 位数
	k    uint64 // 独立哈希函数个数
}

// NewBloomFilter 按预期元素数 n 与目标误判率 fpRate（如 0.01 = 1%）分配定长位图。
func NewBloomFilter(expectedItems int64, fpRate float64) *BloomFilter {
	if expectedItems <= 0 {
		expectedItems = 1024
	}
	if fpRate <= 0 || fpRate >= 1 {
		fpRate = 0.01
	}

	// 标准最优参数公式：m = -n * ln(p) / (ln2)^2，k = (m/n) * ln2
	ln2 := math.Ln2
	mFloat := -float64(expectedItems) * math.Log(fpRate) / (ln2 * ln2)
	m := uint64(math.Ceil(mFloat))
	if m < 64 {
		m = 64
	}
	// 上限保护：最多分配 64MB 位图（5.12 亿 bit），严格守住低内存预算
	const maxBits uint64 = 64 * 1024 * 1024 * 8
	if m > maxBits {
		m = maxBits
	}

	k := uint64(math.Round((float64(m) / float64(expectedItems)) * ln2))
	if k < 2 {
		k = 2
	}
	if k > 8 {
		k = 8
	}

	words := (m + 63) / 64
	return &BloomFilter{
		bits: make([]uint64, words),
		m:    words * 64,
		k:    k,
	}
}

// Add 将账户 ID 加入布隆过滤器（Kirsch-Mitzenmacher 双哈希派生 k 个位置）。
func (bf *BloomFilter) Add(id uint32) {
	h1, h2 := hashPairUint32(id)
	for i := uint64(0); i < bf.k; i++ {
		pos := (h1 + i*h2) % bf.m
		bf.bits[pos>>6] |= 1 << (pos & 63)
	}
}

// MayContain 判断账户 ID 是否可能存在。
// 返回 false 代表 100% 绝对不存在（无假阴性）；返回 true 代表可能存在，需进一步查稀疏索引与数据页。
func (bf *BloomFilter) MayContain(id uint32) bool {
	h1, h2 := hashPairUint32(id)
	for i := uint64(0); i < bf.k; i++ {
		pos := (h1 + i*h2) % bf.m
		if (bf.bits[pos>>6] & (1 << (pos & 63))) == 0 {
			return false
		}
	}
	return true
}

// MemoryBytes 返回位图占用的内存字节数。
func (bf *BloomFilter) MemoryBytes() int {
	return len(bf.bits) * 8
}

// hashPairUint32 使用两套独立位混合函数将 32 位账户 ID 映射到两个均匀分布的 64 位哈希值。
func hashPairUint32(id uint32) (uint64, uint64) {
	x := uint64(id) + 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	h1 := x ^ (x >> 31)

	y := uint64(id)*0x517cc1b727220a95 + 0x2545f4914f6cdd1d
	y = (y ^ (y >> 29)) * 0x94d049bb133111eb
	h2 := (y ^ (y >> 32)) | 1 // 保证奇数步长，避免退化周期
	return h1, h2
}
