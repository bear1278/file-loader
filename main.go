package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"sync"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go <directory> <url1> [url2...]")
		return
	}
	pathName := os.Args[1]
	urls := os.Args[2:]
	wg := sync.WaitGroup{}
	for _, url := range urls {
		wg.Add(1)
		go func(u string) {
			defer wg.Done()
			err := downloadFile(u, pathName)
			if err != nil {
				fmt.Printf("Error downloading %s: %s\n", url, err)
				return
			}
		}(url)
	}
	wg.Wait()
}

func downloadFile(url, savePath string) error {
	filename := path.Base(url)
	fmt.Println("Downloading ", filename)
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
	defer file.Close()
	_, err = io.Copy(file, resp.Body)
	fmt.Println("Finish ", filename)
	return err
}
