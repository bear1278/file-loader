package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go <directory> <url1> [url2...]")
		return
	}
	pathName := os.Args[1]
	urls := os.Args[2:]
	for _, url := range urls {
		err := downloadFile(url, pathName)
		if err != nil {
			fmt.Printf("Error downloading %s: %s\n", url, err)
			return
		}
	}
}

func downloadFile(url, savePath string) error {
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
	filename := path.Base(url)
	file, err := os.Create(savePath + "/" + filename)
	if err != nil {
		return err
	}
	defer file.Close()
	_, err = io.Copy(file, resp.Body)
	return err
}
