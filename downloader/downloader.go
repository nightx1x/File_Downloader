package downloader

import (
	"file-downloader/model"
	"fmt"
	"net/http"
	"os"
	"sync"
	"time"
)


type Downloader struct {
	mu          sync.Mutex
	results     []model.DownloadResult
	client      *http.Client
	workers     int
	downloadDir string
	rateLimit   time.Duration
	retries     int
}


func NewDownloader(workers int) *Downloader {
	if workers <= 0 {
		workers = 4
	}

	client := &http.Client{Timeout: 30 * time.Second}

	downloadDir := "downloads"
	if err := os.MkdirAll(downloadDir, 0o755); err != nil {
		fmt.Printf("❌ Не вдалося створити папку %s: %v\n", downloadDir, err)
	}

	return &Downloader{
		results:     make([]model.DownloadResult, 0),
		client:      client,
		workers:     workers,
		downloadDir: downloadDir,
		rateLimit:   0,
		retries:     1,
	}
}


func (d *Downloader) addResult(res model.DownloadResult) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.results = append(d.results, res)
}


func (d *Downloader) GetResults() []model.DownloadResult {
	d.mu.Lock()
	defer d.mu.Unlock()
	copyResults := make([]model.DownloadResult, len(d.results))
	copy(copyResults, d.results)
	return copyResults
}


func (d *Downloader) DownloadFiles(tasks []model.DownloadTask) {
	totalTasks := len(tasks)
	fmt.Println("📥 ПАРАЛЕЛЬНИЙ DOWNLOADER")
	fmt.Println("=========================")
	fmt.Printf("📋 Завантажень: %d | Воркерів: %d\n\n", totalTasks, d.workers)

	taskChan := make(chan model.DownloadTask, totalTasks)
	resultChan := make(chan model.DownloadResult, totalTasks)
	var wg sync.WaitGroup

	wg.Add(d.workers)
	for i := 1; i <= d.workers; i++ {
		go d.worker(i, taskChan, resultChan, &wg)
	}
	fmt.Printf("🚀 Worker 1..%d запущені\n\n", d.workers)

	for _, t := range tasks {
		taskChan <- t
	}
	close(taskChan)

	go func() {
		wg.Wait()
		close(resultChan)
	}()

	for r := range resultChan {
		d.addResult(r)
		if r.Success {
			fmt.Printf("✅ [Worker %d] %s (%.2fKB, %v)\n",
				r.WorkerID, r.Task.FileName, float64(r.ActualSize)/1024.0, r.Duration)
		} else {
			fmt.Printf("❌ [Worker %d] %s error: %v\n", r.WorkerID, r.Task.FileName, r.Error)
		}
	}

	fmt.Println("🏁 Всі воркери завершили роботу\n")
}

func (d *Downloader) PrintStatistics() {
	results := d.GetResults()
	total := len(results)
	if total == 0 {
		fmt.Println("⚠️ Немає результатів для відображення статистики.")
		return
	}
	var success, failed int
	var totalBytes int64
	perWorker := make(map[int]int)
	var totalDuration time.Duration

	for _, r := range results {
		if r.Success {
			success++
			totalBytes += r.ActualSize
			totalDuration += r.Duration
		} else {
			failed++
		}
		perWorker[r.WorkerID]++
	}

	fmt.Println("📊 СТАТИСТИКА:")
	fmt.Printf("✅ Успішно: %d | ❌ Помилки: %d\n", success, failed)
	fmt.Printf("📦 Розмір: %.2fKB\n", float64(totalBytes)/1024.0)
	if totalDuration > 0 && totalBytes > 0 {
		sec := totalDuration.Seconds()
		if sec > 0 {
			fmt.Printf("⚡ Швидкість: %.2fKB/s\n", (float64(totalBytes)/1024.0)/sec)
		}
	}
	fmt.Print("👷 ")
	for i := 1; i <= d.workers; i++ {
		fmt.Printf("Worker %d: %d файли", i, perWorker[i])
		if i < d.workers {
			fmt.Print(" | ")
		} else {
			fmt.Println()
		}
	}
	fmt.Printf("📁 Збережено в: %s/\n\n", d.downloadDir)

	fmt.Println("🔍 Деталі:")
	for _, r := range results {
		status := "OK"
		if !r.Success {
			status = fmt.Sprintf("ERR: %v", r.Error)
		}
		fmt.Printf("[%s] Worker %d -> %s | %s | %.2fKB | %v\n",
			r.DownloadedAt.Format(time.RFC3339), r.WorkerID, r.Task.FileName,
			status, float64(r.ActualSize)/1024.0, r.Duration)
	}
}
