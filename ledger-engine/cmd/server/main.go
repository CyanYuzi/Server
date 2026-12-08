package main

import (
	"fmt"
	"runtime"

	"ledger-engine/internal/config"
)

func main() {
	wm := config.LoadWatermark("configs/watermark.local.json")
	fmt.Println("=======================================================")
	fmt.Println("   LedgerEngine - 高并发实时账务调度与亿级存储引擎")
	fmt.Println("  ", wm.BannerLine())
	fmt.Printf("   Go Runtime: %s | OS/Arch: %s/%s | CPUs: %d\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.NumCPU())
	fmt.Println("=======================================================")
}
