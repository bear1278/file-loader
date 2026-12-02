package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
	"io"
	"net/http"
	"os"
	"os/signal"
	"path"
	"strconv"
	"sync"
	"time"
)

const chunkSize = 3 * 1024 * 1024
const maxRetries = 3
const retryDelay = 2 * time.Second
const maxConcurrentChunks = 8

var mu1 sync.Mutex
var mu2 sync.Mutex

type DownloadState struct {
	URL              string `json:"url"`
	TotalSize        int64  `json:"total_size"`
	ChunkSize        int    `json:"chunk_size"`
	TotalChunks      int    `json:"total_chunks"`
	DownloadedChunks []bool `json:"downloaded_chunks"`
}

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go <directory> <url1> [url2...]")
		return
	}
	client := &http.Client{Timeout: time.Second * 30}
	pathName := os.Args[1]
	urls := os.Args[2:]
	wg := sync.WaitGroup{}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, os.Interrupt)

	go func() {
		<-sigChan
		fmt.Println("\nInterrupt signal received")
		cancel()
	}()
	for _, url := range urls {
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			err := downloadFile(client, url, pathName, ctx)
			if err != nil {
				fmt.Printf("Error downloading %s: %s\n", url, err)
				return
			}
		}(url)
	}
	wg.Wait()
}

func writeProgressFile(state DownloadState, filename string) error {
	if filename == "" {
		return errors.New("filename is empty")
	}
	data, _ := json.MarshalIndent(state, "", "  ")
	mu1.Lock()
	err := os.WriteFile(filename+".progress", data, 0644)
	mu1.Unlock()
	return err
}

func readProgressFile(filename string) (DownloadState, error) {
	state := DownloadState{}
	if filename == "" {
		return state, errors.New("filename is empty")
	}
	filename = filename + ".progress"
	_, err := os.Stat(filename)
	if err == nil {
		mu1.Lock()
		data, _ := os.ReadFile(filename)
		mu1.Unlock()
		err = json.Unmarshal(data, &state)
	}
	return state, err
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

func downloadFile(client *http.Client, url, savePath string, ctx context.Context) error {
	filename := path.Base(url)
	size, acceptRanges := getMetaData(client, url)
	if size == 0 || !acceptRanges {
		return errors.New("not a valid download file")
	}

	totalChunks := (size + chunkSize - 1) / chunkSize
	state, err := readProgressFile(savePath)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	currentSize := int64(0)
	for _, v := range state.DownloadedChunks {
		if v {
			currentSize += chunkSize
		} else {
			break
		}
	}
	if currentSize > size {
		currentSize = size
	}
	progress := mpb.New()
	bar := progress.AddBar(size,
		mpb.PrependDecorators(decor.Name(filename)),
		mpb.PrependDecorators(decor.Percentage()),
	)
	bar.IncrBy(int(currentSize))
	err = os.MkdirAll(savePath, os.ModePerm)
	if err != nil {
		return err
	}
	savePath = path.Join(savePath, filename)
	file, err := os.Create(savePath)
	if err != nil {
		return err
	}
	err = file.Truncate(size)
	if err != nil {
		return err
	}
	defer file.Close()
	jobs := make(chan int64, totalChunks)
	var wg sync.WaitGroup
	for i := 0; i < maxConcurrentChunks; i++ {
		wg.Add(1)
		go func() {
			lastChunk := int64(0)
			defer wg.Done()
			select {
			case <-ctx.Done():
				updateState(lastChunk, totalChunks, size, savePath, url)
				return
			case chunk := <-jobs:
				lastChunk = chunk
				_ = downloadChunk(client, url, savePath, file, totalChunks, chunk, size, bar)
			}
		}()
	}
	for i := int64(1); i <= totalChunks; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	progress.Wait()
	fmt.Println("Finish ", filename)
	return err
}

func downloadChunk(client *http.Client, url, savePath string, file *os.File, totalChunks, chunk, size int64, bar *mpb.Bar) error {
	var start, end int64
	start = chunkSize * (chunk - 1)
	end += chunkSize*chunk - 1
	if end > size {
		end = size - 1
	}
	state, err := readProgressFile(savePath)
	if os.IsNotExist(err) {
		state = DownloadState{
			URL:              url,
			ChunkSize:        chunkSize,
			TotalChunks:      int(totalChunks),
			TotalSize:        size,
			DownloadedChunks: make([]bool, totalChunks),
		}
		err = writeProgressFile(state, savePath)
		if err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	if state.DownloadedChunks[chunk-1] {
		return nil
	}
	resp, err := getChunkWithRetry(client, url, start, end)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("bad status: %s", resp.Status)
	}
	_, err = file.Seek(start, io.SeekStart)
	if err != nil {
		return err
	}
	mu2.Lock()
	_, err = io.Copy(file, resp.Body)
	mu2.Unlock()
	if err != nil {
		return err
	}
	state.DownloadedChunks[chunk-1] = true
	err = writeProgressFile(state, savePath)
	if err != nil {
		return err
	}
	bar.IncrBy(int(end - start))
	return nil
}

func getChunkWithRetry(client *http.Client, url string, start, end int64) (*http.Response, error) {
	response := &http.Response{}
	err := error(nil)
	for attempt := 0; attempt < maxRetries; attempt++ {
		req, _ := http.NewRequest("GET", url, nil)
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		response, err = client.Do(req)
		if err == nil {
			break
		}

		if attempt < maxRetries-1 {
			time.Sleep(retryDelay)
		}
	}
	return response, err
}

func updateState(chunk, totalChunks, size int64, savePath, url string) {
	state, err := readProgressFile(savePath)
	if os.IsNotExist(err) {
		state = DownloadState{
			URL:              url,
			ChunkSize:        chunkSize,
			TotalChunks:      int(totalChunks),
			TotalSize:        size,
			DownloadedChunks: make([]bool, totalChunks),
		}
	}
	state.DownloadedChunks[chunk] = true
	_ = writeProgressFile(state, savePath)
}
