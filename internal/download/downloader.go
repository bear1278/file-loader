package download

import (
	"context"
	"errors"
	"fmt"
	"github.com/bear1278/file-loader/config"
	"github.com/bear1278/file-loader/internal/net"
	filestate "github.com/bear1278/file-loader/internal/state"
	"github.com/bear1278/file-loader/internal/ui"
	"golang.org/x/sync/errgroup"
	"io"
	"net/http"
	"os"
	"path"
	"sync"
)

type Downloader struct {
	mu       sync.Mutex
	client   *net.Client
	cfg      *config.Config
	ctx      context.Context
	filePath string
	state    *filestate.State
	bar      *ui.Progress
}

func NewDownloader(cfg *config.Config, ctx context.Context, url, pathName string) (*Downloader, error) {
	err := os.MkdirAll(pathName, os.ModePerm)
	if err != nil {
		return nil, err
	}
	client := net.NewClient(url, cfg)
	fileName := path.Base(url)
	filePath := path.Join(pathName, fileName)
	size, acceptRanges := client.GetMetaData()
	totalChunks := (size + int64(cfg.ChunkSize) - 1) / int64(cfg.ChunkSize)
	if size == 0 || !acceptRanges {
		return nil, errors.New("not a valid download file")
	}
	state, err := filestate.NewState(filePath, url, cfg.ChunkSize, size, totalChunks)
	if err != nil {
		return nil, err
	}
	progress := ui.NewProgress(size, fileName, cfg.ChunkSize)
	return &Downloader{
		client:   client,
		cfg:      cfg,
		ctx:      ctx,
		filePath: filePath,
		state:    state,
		bar:      progress,
	}, nil
}

func (d *Downloader) Run() (err error) {
	defer func() {
		if err != nil {
			d.bar.Abort()
		}
		d.bar.Wait()
	}()
	d.bar.Init(d.state.GetCountLoadedChunks())

	d.mu.Lock()
	file, err := os.Create(d.filePath)
	d.mu.Unlock()
	if err != nil {
		return err
	}
	d.mu.Lock()
	err = file.Truncate(d.state.GetSize())
	d.mu.Unlock()
	if err != nil {
		return err
	}
	defer file.Close()
	jobs := make(chan int, d.state.GetTotalChunks())
	g, ctx := errgroup.WithContext(d.ctx)
	for i := 0; i < d.cfg.MaxConcurrentChunks; i++ {
		g.Go(func() error {
			for {
				select {
				case <-ctx.Done():
					return ctx.Err()
				case idx, ok := <-jobs:
					if !ok {
						return nil
					}
					if d.state.GetState(idx) {
						continue
					}
					if err := d.downloadChunk(ctx, file, idx); err != nil {
						return fmt.Errorf("chunk %d: %w", idx, err)
					}
				}
			}
		})
	}
	g.Go(func() error {
		defer close(jobs)
		for idx := 0; idx < d.state.GetTotalChunks(); idx++ {
			if d.state.GetState(idx) {
				continue
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case jobs <- idx:
			}
		}
		return nil
	})

	if err := g.Wait(); err != nil {
		return err
	}
	d.bar.Init(d.state.GetCountLoadedChunks())
	fmt.Println("Finish ", d.filePath)
	return err
}

func (d *Downloader) openFile() (*os.File, error) {
	file, err := os.OpenFile(d.filePath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open %s: %w", d.filePath, err)
	}

	info, err := file.Stat()
	if err != nil {
		file.Close()
		return nil, fmt.Errorf("stat %s: %w", d.filePath, err)
	}

	if info.Size() != d.state.GetSize() {
		if d.state.GetCountLoadedChunks() > 0 {
			if err := d.state.Reset(); err != nil {
				file.Close()
				return nil, fmt.Errorf("reset state: %w", err)
			}
		}
		if err := file.Truncate(d.state.GetSize()); err != nil {
			file.Close()
			return nil, fmt.Errorf("truncate %s to %d: %w", d.filePath, d.state.GetSize(), err)
		}
	}

	return file, nil
}

func (d *Downloader) downloadChunk(ctx context.Context, file *os.File, chunk int) error {
	var start, end int
	start = d.cfg.ChunkSize * (chunk)
	end = min(start+d.cfg.ChunkSize, int(d.state.GetSize())) - 1
	if end > int(d.state.GetSize()) {
		end = int(d.state.GetSize() - 1)
	}
	if d.state.GetState(chunk) {
		return nil
	}
	resp, err := d.client.GetChunkWithRetry(ctx, start, end)
	if err != nil {
		return nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("bad status: %s", resp.Status)
	}
	d.mu.Lock()
	_, err = file.Seek(int64(start), io.SeekStart)
	if err != nil {
		d.mu.Unlock()
		return err
	}
	_, err = io.Copy(file, resp.Body)
	d.mu.Unlock()
	if err != nil {
		return err
	}
	err = d.state.MarkState(chunk)
	if err != nil {
		return err
	}
	d.bar.Increment()
	return nil
}
