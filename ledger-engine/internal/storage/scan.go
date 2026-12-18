package storage

import (
	"bufio"
	"bytes"
	"fmt"
	"os"
)

// ScanResult 保存顺序扫描原始 CSV 文件查账的统计结果（用于与后续索引查询做性能对比）。
type ScanResult struct {
	AccountID   uint32
	Found       bool
	BalanceYuan int64 // 原始 CSV 中该账户所有出现记录的余额总和（单位：元）
	MatchRows   int   // 该账户在文件中一共出现了多少行
	TotalRows   int64 // 本次扫描实际读取的总行数
}

// ScanBalanceCSV 从头到尾顺序扫描未合并的 CSV 文件，累加 targetID 的全部记录余额。
// 注意：因为原始 CSV 允许同一账户 ID 重复出现，即使在第 1 行找到了 targetID，
// 也必须扫完整个文件才能算出真实余额（最坏/平均/最好时间复杂度全都是 O(N)）。
func ScanBalanceCSV(csvPath string, targetID uint32) (ScanResult, error) {
	f, err := os.Open(csvPath)
	if err != nil {
		return ScanResult{}, err
	}
	defer f.Close()

	// 使用 1MB 缓冲减少 read() 系统调用次数
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	res := ScanResult{AccountID: targetID}
	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		id, bal, ok := ParseCSVLine(line)
		if !ok {
			continue
		}
		res.TotalRows++
		if id == targetID {
			res.Found = true
			res.MatchRows++
			res.BalanceYuan += bal
		}
	}
	if err := scanner.Err(); err != nil {
		return ScanResult{}, fmt.Errorf("scan csv failed: %w", err)
	}
	return res, nil
}

// ParseCSVLine 高效解析形如 "1179572757,12345" 的单行字节切片，避免 strings.Split 产生大量临时堆内存。
func ParseCSVLine(line []byte) (id uint32, balanceYuan int64, ok bool) {
	line = bytes.TrimSpace(line)
	comma := bytes.IndexByte(line, ',')
	if comma <= 0 || comma >= len(line)-1 {
		return 0, 0, false
	}

	var parsedID uint64
	for _, b := range line[:comma] {
		if b < '0' || b > '9' {
			return 0, 0, false
		}
		parsedID = parsedID*10 + uint64(b-'0')
	}

	var parsedBal int64
	var neg bool
	balBytes := line[comma+1:]
	if len(balBytes) > 0 && balBytes[0] == '-' {
		neg = true
		balBytes = balBytes[1:]
	}
	if len(balBytes) == 0 {
		return 0, 0, false
	}
	for _, b := range balBytes {
		if b < '0' || b > '9' {
			return 0, 0, false
		}
		parsedBal = parsedBal*10 + int64(b-'0')
	}
	if neg {
		parsedBal = -parsedBal
	}
	return uint32(parsedID), parsedBal, true
}
