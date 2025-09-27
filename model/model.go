package model

import "time"

type DownloadTask struct {
	URL      string
	FileName string
	Size     int64
}

type DownloadResult struct {
	Task         DownloadTask
	WorkerID     int
	Success      bool
	Error        error
	Duration     time.Duration
	ActualSize   int64
	DownloadedAt time.Time
}
