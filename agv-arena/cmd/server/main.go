package main

import (
	"fmt"
	"runtime"
)

func main() {
	fmt.Println("=======================================================")
	fmt.Println("   AGV-Arena Server - 多房间实时状态同步游戏服务端")
	fmt.Printf("   Go Runtime: %s | OS/Arch: %s/%s\n",
		runtime.Version(), runtime.GOOS, runtime.GOARCH)
	fmt.Println("=======================================================")
}
