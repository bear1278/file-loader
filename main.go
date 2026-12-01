package main

import (
	"encoding/json"
	"errors"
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
const maxRetries = 3
const retryDelay = 2 * time.Second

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

func writeProgressFile(state DownloadState, filename string) error {
	if filename == "" {
		return errors.New("filename is empty")
	}
	data, _ := json.MarshalIndent(state, "", "  ")
	return os.WriteFile(filename+".progress", data, 0644)
}

func readProgressFile(filename string) (DownloadState, error) {
	state := DownloadState{}
	if filename == "" {
		return state, errors.New("filename is empty")
	}
	filename = filename + ".progress"
	_, err := os.Stat(filename)
	if err == nil {
		data, _ := os.ReadFile(filename)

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

func downloadFile(client *http.Client, url, savePath string) error {
	filename := path.Base(url)
	size, acceptRanges := getMetaData(client, url)
	if size == 0 || !acceptRanges {
		return errors.New("not a valid download file")
	}
	totalChunks := (size + chunkSize - 1) / chunkSize
	var start, end int64
	end = chunkSize - 1
	if end > size {
		end = size - 1
	}
	err := os.MkdirAll(savePath, os.ModePerm)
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
	for i := int64(1); i <= totalChunks; i++ {
		if state.DownloadedChunks[i-1] {
			continue
		}
		resp, err := getChunkWithRetry(client, url, start, end)
		if err != nil {
			return err
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusPartialContent {
			return fmt.Errorf("bad status: %s", resp.Status)
		}
		_, err = file.Seek(start, io.SeekStart)
		if err != nil {
			return err
		}
		_, err = io.Copy(file, resp.Body)
		if err != nil {
			return err
		}
		state.DownloadedChunks[i-1] = true
		err = writeProgressFile(state, savePath)
		if err != nil {
			return err
		}
		start = chunkSize * (i - 1)
		end += (chunkSize * i) - 1
		if end > size {
			end = size - 1
		}
	}

	fmt.Println("Finish ", filename)
	return err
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
