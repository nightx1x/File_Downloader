package main

import (
	"file-downloader/downloader"
	"file-downloader/model"
)

func main() {
	tasks := []model.DownloadTask{
		{"https://httpbin.org/json", "test_json.json", 1024},
		{"https://httpbin.org/xml", "test_xml.xml", 2048},
		{"https://jsonplaceholder.typicode.com/posts/1", "post_1.json", 1024},
		{"https://jsonplaceholder.typicode.com/users", "users.json", 8192},
		{"https://api.github.com/repos/golang/go", "golang_repo.json", 4096},
		{"https://httpbin.org/delay/2", "delayed_response.json", 1024},
	}

	d := downloader.NewDownloader(3)
	d.DownloadFiles(tasks)
	d.PrintStatistics()

}
