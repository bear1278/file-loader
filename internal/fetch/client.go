package fetch

import (
	"context"
	"fmt"
	"github.com/bear1278/file-loader/config"
	"net/http"
	"strconv"
	"time"
)

type Client struct {
	client *http.Client
	cfg    *config.Config
	url    string
}

func NewClient(url string, cfg *config.Config) *Client {
	client := &http.Client{Timeout: cfg.Timeout}
	return &Client{client: client, cfg: cfg, url: url}
}

func (c *Client) GetMetaData(ctx context.Context) (int64, bool) {
	var size int64 = 0
	req, err := http.NewRequestWithContext(ctx, "HEAD", c.url, nil)
	if err != nil {
		return 0, false
	}
	resp, err := c.client.Do(req)
	if err != nil {
		return size, false
	}
	if resp.StatusCode != http.StatusOK {
		return size, false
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

func (c *Client) GetChunkWithRetry(ctx context.Context, start, end int) (*http.Response, error) {
	response := &http.Response{}
	globalErr := error(nil)
	for attempt := 0; attempt < c.cfg.MaxRetries; attempt++ {
		req, err := http.NewRequestWithContext(ctx, "GET", c.url, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", start, end))
		response, err = c.client.Do(req)
		if err == nil {
			break
		}
		globalErr = err
		if attempt < c.cfg.MaxRetries-1 {
			time.Sleep(c.cfg.RetryDelay)
		}
	}
	return response, globalErr
}
