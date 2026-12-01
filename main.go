package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"strconv"
	"sync"
	"time"
)

const chunkSize = 1 * 1024 * 1024

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go <directory> <url1> [url2...]")
		return
	}
	client := &http.Client{Timeout: time.Second * 30}
	pathName := os.Args[1]
	urls := os.Args[2:]
	wg := sync.WaitGroup{}
	for _, url := range urls {
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			err := downloadFile(client, url, pathName)
			if err != nil {
				fmt.Printf("Error downloading %s: %s\n", url, err)
				return
			}
		}(url)
	}
	wg.Wait()
}

func getMetaData(client *http.Client, url string) (int64, bool) {
	var size int64 = 0
	resp, err := client.Head(url)
	if err != nil {
		return 0, false
	}
	defer resp.Body.Close()
	contentLength := resp.Header.Get("Content-Length")
	acceptRanges := resp.Header.Get("Accept-Ranges")
	if contentLength != "" {
		size, err = strconv.ParseInt(contentLength, 10, 64)
		if err != nil {
			return 0, false
		}
	}
	return size, acceptRanges == "bytes"
}

func downloadFile(client *http.Client, url, savePath string) error {
	filename := path.Base(url)
	size, acceptRanges := getMetaData(client, url)
	totalChunks := (size + chunkSize - 1) / chunkSize
	fmt.Println("Size: ", size)
	fmt.Println("AcceptRanges: ", acceptRanges)
	fmt.Println("Downloading ", filename)
	fmt.Println("Count of chunks ", totalChunks)
	var i int64 = 1
	var start, end int64
	end = chunkSize - 1
	for ; i <= totalChunks; i++ {
		fmt.Println("Chunk ", i, " bytes: ", start, "-", end)
		start = end + 1
		end += chunkSize
		if end > size {
			end = size
		}
	}
	err := os.MkdirAll(savePath, os.ModePerm)
	if err != nil {
		return err
	}
	resp, err := http.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("bad status: %s", resp.Status)
	}
	file, err := os.Create(savePath + "/" + filename)
	if err != nil {
		return err
	}
	err = file.Truncate(size)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = io.Copy(file, resp.Body)
	fmt.Println("Finish ", filename)
	return err
}
