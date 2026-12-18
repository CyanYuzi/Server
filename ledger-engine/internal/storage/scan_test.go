package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestScanBalanceCSV(t *testing.T) {
	dir := t.TempDir()
	csvPath := filepath.Join(dir, "sample.csv")

	content := "1179572757,12345\n" +
		"2045514596,23456\n" +
		"1179572757,10000\n" +
		"2064098435,34567\n" +
		"1179572757,55\n"
	if err := os.WriteFile(csvPath, []byte(content), 0644); err != nil {
		t.Fatalf("write sample csv failed: %v", err)
	}

	// 1. 存在且重复出现 3 次的账户：余额应为 12345 + 10000 + 55 = 22400
	res, err := ScanBalanceCSV(csvPath, 1179572757)
	if err != nil {
		t.Fatalf("ScanBalanceCSV failed: %v", err)
	}
	if !res.Found || res.MatchRows != 3 || res.BalanceYuan != 22400 || res.TotalRows != 5 {
		t.Fatalf("unexpected scan result: %+v", res)
	}

	// 2. 不存在的账户
	miss, err := ScanBalanceCSV(csvPath, 1999999999)
	if err != nil {
		t.Fatalf("ScanBalanceCSV miss failed: %v", err)
	}
	if miss.Found || miss.MatchRows != 0 || miss.TotalRows != 5 {
		t.Fatalf("unexpected miss result: %+v", miss)
	}
}
