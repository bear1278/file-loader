package main

import (
	"fmt"
	"os"
)

func main() {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go <directory> <url1> [url2...]")
		return
	}
	path := os.Args[1]
	urls := os.Args[2:]
	fmt.Printf("Directory %s\n", path)
	fmt.Println("Urls: ")
	for _, url := range urls {
		fmt.Println(url)
	}
}
