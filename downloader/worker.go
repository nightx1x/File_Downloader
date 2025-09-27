package downloader

import (
	"file-downloader/model"
	"fmt"
	"sync"
	"time"
)

func (d *Downloader) worker(workerID int, taskChan <-chan model.DownloadTask, resultChan chan<- model.DownloadResult, wg *sync.WaitGroup) {
	defer wg.Done()

	for task := range taskChan {
		fmt.Printf("⬇️ Worker %d: %s\n", workerID, task.FileName)
		var res model.DownloadResult
		var lastErr error

		for attempt := 1; attempt <= d.retries; attempt++ {
			res = d.downloadFile(task, workerID)
			if res.Success {
				lastErr = nil
				break
			}
			lastErr = res.Error
			fmt.Printf("⚠️ [Worker %d] Помилка (спроба %d/%d) при %s: %v\n",
				workerID, attempt, d.retries, task.FileName, res.Error)
			time.Sleep(500 * time.Millisecond)
		}

		if lastErr != nil {
			res.Error = lastErr
			res.Success = false
		}

		resultChan <- res

		if d.rateLimit > 0 {
			time.Sleep(d.rateLimit)
		}
	}

	fmt.Printf("🏁 Worker %d завершив роботу\n", workerID)
}
