package config

import (
	"encoding/json"
	"fmt"
	"os"
)

// Watermark 保存实验指导书要求的学号与姓名水印信息。
// 优先读取环境变量，其次读取本地私有配置文件 configs/watermark.local.json，避免隐私写死在源码中。
type Watermark struct {
	StudentID   string `json:"student_id"`
	StudentName string `json:"student_name"`
}

// LoadWatermark 加载水印配置。
func LoadWatermark(localPath string) Watermark {
	wm := Watermark{
		StudentID:   os.Getenv("STUDENT_ID"),
		StudentName: os.Getenv("STUDENT_NAME"),
	}
	if wm.StudentID != "" && wm.StudentName != "" {
		return wm
	}

	data, err := os.ReadFile(localPath)
	if err == nil {
		_ = json.Unmarshal(data, &wm)
	}

	if wm.StudentID == "" {
		wm.StudentID = "未配置学号(请创建configs/watermark.local.json)"
	}
	if wm.StudentName == "" {
		wm.StudentName = "未配置姓名"
	}
	return wm
}

// BannerLine 生成用于终端界面和测试日志打印的防伪水印行。
func (w Watermark) BannerLine() string {
	return fmt.Sprintf("[实验水印 | 学号: %s | 姓名: %s]", w.StudentID, w.StudentName)
}
