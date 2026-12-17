package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"

	"github.com/bear1278/file-loader/config"
	"github.com/bear1278/file-loader/internal/download"
	"golang.org/x/sync/errgroup"
)

func main() {
	os.Exit(run())
}

func run() int {
	if len(os.Args) < 3 {
		fmt.Println("Usage: go run main.go <directory> <url1> [url2...]")
		return 1
	}
	cfg, err := config.Init()
	if err != nil {
		fmt.Println(err.Error())
		return 1
	}
	pathName := os.Args[1]
	urls := os.Args[2:]

	// Ctrl+C cancels the context, which every downloader and HTTP request
	// listens on, so in-flight chunks are stopped cleanly instead of killing
	// the process mid-write.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Every URL downloads in its own goroutine; the first error cancels the
	// rest through the errgroup-derived context inside each Downloader.
	g := new(errgroup.Group)

	for _, u := range urls {
		u := u
		g.Go(func() error {
			downloader, err := download.NewDownloader(cfg, ctx, u, pathName)
			if err != nil {
				return fmt.Errorf("%s: %w", u, err)
			}
			if err := downloader.Run(); err != nil {
				return fmt.Errorf("%s: %w", u, err)
			}
			return nil
		})
	}

	if err := g.Wait(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		return 1
	}
	return 0
}
