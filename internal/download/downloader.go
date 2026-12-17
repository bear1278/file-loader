package download

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"sync"

	"github.com/bear1278/file-loader/config"
	"github.com/bear1278/file-loader/internal/fetch"
	filestate "github.com/bear1278/file-loader/internal/state"
	"github.com/bear1278/file-loader/internal/ui"
	"golang.org/x/sync/errgroup"
)

// Downloader fetches a single file in parallel chunks over HTTP range
// requests. Chunk completion is tracked in a .progress file, so an
// interrupted download can be picked up where it left off.
type Downloader struct {
	mu       sync.Mutex // guards the shared file handle: workers seek+write one at a time
	client   *fetch.Client
	cfg      *config.Config
	ctx      context.Context
	filePath string
	state    *filestate.State
	bar      *ui.Progress
}

// NewDownloader probes the URL with a HEAD request and prepares everything
// needed to download it into pathName. The server must report a content
// length and support range requests, otherwise chunked downloading is
// impossible and we bail out early.
func NewDownloader(cfg *config.Config, ctx context.Context, url, pathName string) (*Downloader, error) {
	err := os.MkdirAll(pathName, os.ModePerm)
	if err != nil {
		return nil, err
	}
	client := fetch.NewClient(url, cfg)
	fileName := path.Base(url)
	filePath := path.Join(pathName, fileName)
	size, acceptRanges := client.GetMetaData(ctx)
	totalChunks := (size + int64(cfg.ChunkSize) - 1) / int64(cfg.ChunkSize)
	if size == 0 || !acceptRanges {
		return nil, errors.New("server does not support range requests or reports no file size")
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

// Run downloads every chunk that is still missing. Completed chunks from a
// previous run are skipped, which is what makes resuming possible.
func (d *Downloader) Run() (err error) {
	defer func() {
		if err != nil {
			d.bar.Abort()
		}
		d.bar.Wait()
	}()
	// Seed the bar with the bytes already on disk from an earlier run.
	d.bar.Init(d.state.GetCountLoadedChunks())

	d.mu.Lock()
	file, err := d.openFile()
	d.mu.Unlock()
	if err != nil {
		return err
	}
	defer file.Close()

	jobs := make(chan int, d.state.GetTotalChunks())
	g, ctx := errgroup.WithContext(d.ctx)
	// Fixed pool of workers pulling chunk indexes off the jobs channel.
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
	// Producer: queue everything that hasn't been downloaded yet, then close
	// the channel so the workers can drain and exit.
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

	return g.Wait()
}

// openFile opens (or creates) the target file and makes sure its size matches
// what the server reported. A mismatch means the file changed on the server
// since the old progress was recorded, so the saved chunk map is no longer
// trustworthy and gets reset.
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

// downloadChunk fetches one range of the file and writes it at the matching
// offset. The range end is clamped to the file size because the last chunk is
// usually smaller than ChunkSize.
func (d *Downloader) downloadChunk(ctx context.Context, file *os.File, chunk int) error {
	start := d.cfg.ChunkSize * chunk
	end := min(start+d.cfg.ChunkSize, int(d.state.GetSize())) - 1
	if d.state.GetState(chunk) {
		return nil
	}
	resp, err := d.client.GetChunkWithRetry(ctx, start, end)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusPartialContent {
		return fmt.Errorf("bad status: %s", resp.Status)
	}
	// All workers share one *os.File, and Seek+Write is not atomic, so the
	// lock keeps chunks from landing at each other's offsets.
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
	// Only mark the chunk done once the bytes are on disk, otherwise a crash
	// would leave us claiming data we never wrote.
	err = d.state.MarkState(chunk)
	if err != nil {
		return err
	}
	d.bar.Increment()
	return nil
}
