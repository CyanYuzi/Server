package storage

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

const (
	defaultBucketCount = 64
	rawEntrySize       = 12 // 临时桶里的未合并原始记录：AccountID(4B) + BalanceYuan(8B)
	rangeMinID         = uint64(1_000_000_000)
	rangeMaxID         = uint64(2_147_483_648) // Linux glibc RAND_MAX + 1
)

// CompactStats 记录外部归并转换的执行统计（用于实验报告分析）。
type CompactStats struct {
	InputRows      int64
	UniqueAccounts int64
	OutputBytes    int64
	Buckets        int
}

// rangeBucket 按账户 ID 区间映射到 [0, numBuckets-1]。
// 该函数对任意 uint32 严格单调不减，保证按 0..N-1 顺序拼接各桶后全局有序，省去多路归并堆。
func rangeBucket(id uint32, numBuckets int) int {
	if numBuckets <= 1 || uint64(id) <= rangeMinID {
		return 0
	}
	if uint64(id) >= rangeMaxID {
		return numBuckets - 1
	}
	b := int((uint64(id) - rangeMinID) * uint64(numBuckets) / (rangeMaxID - rangeMinID))
	if b >= numBuckets {
		return numBuckets - 1
	}
	return b
}

// CompactCSVToDat 将变长、含重复记录的原始 CSV 归并转换为“去重、全局有序、16字节定长”的二进制文件。
func CompactCSVToDat(csvPath, datPath, tempDir string, numBuckets int) (CompactStats, error) {
	if numBuckets <= 0 {
		numBuckets = defaultBucketCount
	}
	if err := os.MkdirAll(filepath.Dir(datPath), 0755); err != nil {
		return CompactStats{}, err
	}
	workDir, err := os.MkdirTemp(tempDir, "ledger-buckets-*")
	if err != nil {
		return CompactStats{}, err
	}
	defer os.RemoveAll(workDir)

	// 第一趟：流式扫描原始 CSV，按 ID 区间分流写入 64 个临时桶文件
	bucketPaths, inputRows, err := partitionCSV(csvPath, workDir, numBuckets)
	if err != nil {
		return CompactStats{}, err
	}

	// 第二趟：按 0..numBuckets-1 顺序逐桶读入内存去重排序，直接追加写出定长 16 字节数据文件
	tmpOutPath := datPath + ".tmp"
	outFile, err := os.Create(tmpOutPath)
	if err != nil {
		return CompactStats{}, err
	}
	outBuf := bufio.NewWriterSize(outFile, 1024*1024)

	var uniqueTotal int64
	for _, bPath := range bucketPaths {
		cnt, err := mergeSingleBucket(bPath, outBuf)
		if err != nil {
			_ = outFile.Close()
			_ = os.Remove(tmpOutPath)
			return CompactStats{}, err
		}
		uniqueTotal += cnt
		// 处理完一个桶立刻删掉它的临时文件，节省磁盘峰值占用
		_ = os.Remove(bPath)
	}

	if err := outBuf.Flush(); err != nil {
		_ = outFile.Close()
		_ = os.Remove(tmpOutPath)
		return CompactStats{}, err
	}
	if err := outFile.Sync(); err != nil {
		_ = outFile.Close()
		_ = os.Remove(tmpOutPath)
		return CompactStats{}, err
	}
	if err := outFile.Close(); err != nil {
		_ = os.Remove(tmpOutPath)
		return CompactStats{}, err
	}
	if err := os.Rename(tmpOutPath, datPath); err != nil {
		_ = os.Remove(tmpOutPath)
		return CompactStats{}, err
	}

	return CompactStats{
		InputRows:      inputRows,
		UniqueAccounts: uniqueTotal,
		OutputBytes:    uniqueTotal * RecordSize,
		Buckets:        numBuckets,
	}, nil
}

// partitionCSV 第一趟流式分流：读原始 CSV -> 写入 12 字节紧凑临时桶文件。
func partitionCSV(csvPath, workDir string, numBuckets int) ([]string, int64, error) {
	src, err := os.Open(csvPath)
	if err != nil {
		return nil, 0, err
	}
	defer src.Close()

	paths := make([]string, numBuckets)
	files := make([]*os.File, numBuckets)
	writers := make([]*bufio.Writer, numBuckets)
	cleanup := func() {
		for _, f := range files {
			if f != nil {
				_ = f.Close()
			}
		}
	}

	for i := 0; i < numBuckets; i++ {
		p := filepath.Join(workDir, fmt.Sprintf("bucket_%02d.tmp", i))
		f, err := os.Create(p)
		if err != nil {
			cleanup()
			return nil, 0, err
		}
		paths[i] = p
		files[i] = f
		writers[i] = bufio.NewWriterSize(f, 64*1024) // 64 个桶合计写缓冲仅 4MB
	}

	scanner := bufio.NewScanner(src)
	scanner.Buffer(make([]byte, 1024*1024), 1024*1024)

	var raw [rawEntrySize]byte
	var inputRows int64
	for scanner.Scan() {
		id, balYuan, ok := ParseCSVLine(scanner.Bytes())
		if !ok {
			continue
		}
		inputRows++
		b := rangeBucket(id, numBuckets)
		binary.LittleEndian.PutUint32(raw[0:4], id)
		binary.LittleEndian.PutUint64(raw[4:12], uint64(balYuan))
		if _, err := writers[b].Write(raw[:]); err != nil {
			cleanup()
			return nil, 0, err
		}
	}
	if err := scanner.Err(); err != nil {
		cleanup()
		return nil, 0, err
	}

	for i := 0; i < numBuckets; i++ {
		if err := writers[i].Flush(); err != nil {
			cleanup()
			return nil, 0, err
		}
		if err := files[i].Close(); err != nil {
			cleanup()
			return nil, 0, err
		}
	}
	return paths, inputRows, nil
}

// mergeSingleBucket 读取单个临时桶文件（每条 12 字节：AccountID uint32 + BalanceYuan int64），
// 将重复账户余额累加并换算为“分”（×100），按 AccountID 升序排序后以 16 字节定长格式写入 out。
func mergeSingleBucket(bucketPath string, out *bufio.Writer) (int64, error) {
	f, err := os.Open(bucketPath)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	br := bufio.NewReaderSize(f, 256*1024)

	merged := make(map[uint32]int64)
	var raw [rawEntrySize]byte
	for {
		if _, err := io.ReadFull(br, raw[:]); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return 0, err
		}
		id := binary.LittleEndian.Uint32(raw[0:4])
		balYuan := int64(binary.LittleEndian.Uint64(raw[4:12]))
		merged[id] += balYuan * 100
	}

	records := make([]Record, 0, len(merged))
	for id, bal := range merged {
		records = append(records, Record{AccountID: id, BalanceCents: bal})
	}
	sort.Slice(records, func(i, j int) bool {
		return records[i].AccountID < records[j].AccountID
	})

	var recBuf [RecordSize]byte
	for _, record := range records {
		EncodeRecord(recBuf[:], record)
		if _, err := out.Write(recBuf[:]); err != nil {
			return 0, err
		}
	}
	return int64(len(records)), nil
}
