package config

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
)

type Watermark struct {
	StudentID   string `json:"student_id"`
	StudentName string `json:"student_name"`
}

func LoadWatermark(path string) Watermark {
	wm := Watermark{
		StudentID:   strings.TrimSpace(os.Getenv("STUDENT_ID")),
		StudentName: strings.TrimSpace(os.Getenv("STUDENT_NAME")),
	}
	if wm.StudentID != "" && wm.StudentName != "" {
		return wm
	}
	if path != "" {
		if raw, err := os.ReadFile(path); err == nil {
			var fileWM Watermark
			if json.Unmarshal(raw, &fileWM) == nil {
				if wm.StudentID == "" {
					wm.StudentID = strings.TrimSpace(fileWM.StudentID)
				}
				if wm.StudentName == "" {
					wm.StudentName = strings.TrimSpace(fileWM.StudentName)
				}
			}
		}
	}
	if wm.StudentID == "" {
		wm.StudentID = "YOUR_STUDENT_ID"
	}
	if wm.StudentName == "" {
		wm.StudentName = "YOUR_NAME"
	}
	return wm
}

func (w Watermark) BannerLine() string {
	return fmt.Sprintf("[实验水印 | 学号: %s | 姓名: %s]", w.StudentID, w.StudentName)
}
