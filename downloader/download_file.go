package downloader

import (
	"file-downloader/model"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"time"
)

func (d *Downloader) downloadFile(task model.DownloadTask, workerID int) model.DownloadResult {
	start := time.Now()
	res := model.DownloadResult{
		Task:         task,
		WorkerID:     workerID,
		Success:      false,
		DownloadedAt: time.Now(),
	}

	outPath := filepath.Join(d.downloadDir, task.FileName)
	req, err := http.NewRequest("GET", task.URL, nil)
	if err != nil {
		res.Error = err
		res.Duration = time.Since(start)
		return res
	}
	req.Header.Set("User-Agent", "Go-Parallel-Downloader/1.0")

	resp, err := d.client.Do(req)
	if err != nil {
		res.Error = err
		res.Duration = time.Since(start)
		return res
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		res.Error = fmt.Errorf("bad status code: %d %s", resp.StatusCode, resp.Status)
		res.Duration = time.Since(start)
		return res
	}

	outFile, err := os.Create(outPath)
	if err != nil {
		res.Error = err
		res.Duration = time.Since(start)
		return res
	}
	defer outFile.Close()

	written, err := io.Copy(outFile, resp.Body)
	if err != nil {
		res.Error = err
		res.Duration = time.Since(start)
		return res
	}

	res.Success = true
	res.ActualSize = written
	res.Duration = time.Since(start)
	return res
}
