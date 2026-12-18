package storage

import (
	"os"
	"path/filepath"
	"testing"
)

func TestEncodeDecodeRecord(t *testing.T) {
	want := Record{
		AccountID:    2045514596,
		BalanceCents: 12345678901,
		Flags:        7,
	}
	var buf [RecordSize]byte
	EncodeRecord(buf[:], want)
	got := DecodeRecord(buf[:])
	if got != want {
		t.Fatalf("Encode/Decode mismatch: want=%+v, got=%+v", want, got)
	}
}

func TestCompactCSVToDat(t *testing.T) {
	dir := t.TempDir()
	csvPath := filepath.Join(dir, "raw.csv")
	datPath := filepath.Join(dir, "accounts.dat")

	// 构造覆盖多个区间的含重复记录测试数据（含小 ID、实验二指定 ID 及多桶分布）
	rawCSV := "" +
		"2045514596,23456\n" +
		"1179572757,12345\n" +
		"42,100\n" +
		"2085939837,900\n" +
		"1179572757,10000\n" +
		"42,250\n" +
		"2045514596,44\n" +
		"1500000000,777\n"

	if err := os.WriteFile(csvPath, []byte(rawCSV), 0644); err != nil {
		t.Fatalf("write raw csv failed: %v", err)
	}

	stats, err := CompactCSVToDat(csvPath, datPath, dir, 16)
	if err != nil {
		t.Fatalf("CompactCSVToDat failed: %v", err)
	}

	if stats.InputRows != 8 || stats.UniqueAccounts != 5 || stats.OutputBytes != 5*RecordSize {
		t.Fatalf("unexpected compact stats: %+v", stats)
	}

	// 读取生成的定长二进制文件，验证：1) 长度精确；2) 全局严格升序；3) 余额去重累加且正确换算为分
	data, err := os.ReadFile(datPath)
	if err != nil {
		t.Fatalf("read dat failed: %v", err)
	}
	if len(data) != 5*RecordSize {
		t.Fatalf("expected %d bytes, got %d", 5*RecordSize, len(data))
	}

	expected := []Record{
		{AccountID: 42, BalanceCents: 350 * 100},
		{AccountID: 1179572757, BalanceCents: 22345 * 100},
		{AccountID: 1500000000, BalanceCents: 777 * 100},
		{AccountID: 2045514596, BalanceCents: 23500 * 100},
		{AccountID: 2085939837, BalanceCents: 900 * 100},
	}

	for i, want := range expected {
		off := i * RecordSize
		got := DecodeRecord(data[off : off+RecordSize])
		if got != want {
			t.Fatalf("record[%d] mismatch: want=%+v, got=%+v", i, want, got)
		}
	}
}
