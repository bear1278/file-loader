package state

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"sync"
)

// DownloadState is the on-disk snapshot of a download. It is stored as JSON
// next to the target file with a .progress suffix, which is what allows an
// interrupted run to resume instead of starting over.
type DownloadState struct {
	URL              string `json:"url"`
	TotalSize        int64  `json:"total_size"`
	ChunkSize        int    `json:"chunk_size"`
	TotalChunks      int    `json:"total_chunks"`
	DownloadedChunks []bool `json:"downloaded_chunks"`
}

// State is the concurrency-safe owner of DownloadState. Every mutation is
// persisted immediately, so even a hard kill loses at most the chunk that was
// in flight.
type State struct {
	progressPath  string
	downloadState DownloadState
	mu            sync.Mutex
}

// NewState loads an existing progress file for filePath, or creates a fresh
// one. If the saved state disagrees with reality (different URL, size or
// chunk layout), it is rewritten from scratch because the old chunk map would
// describe a different set of byte ranges.
func NewState(filePath, url string, chunkSize int, size, totalChunks int64) (*State, error) {
	progressPath := filePath + ".progress"
	state := State{progressPath: progressPath}
	err := state.Load()
	if errors.Is(err, os.ErrNotExist) {
		err = state.rewrite(url, chunkSize, size, totalChunks)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else if state.downloadState.TotalSize != size || state.downloadState.TotalChunks != int(totalChunks) || state.downloadState.ChunkSize != chunkSize || url != state.downloadState.URL {
		err = state.rewrite(url, chunkSize, size, totalChunks)
		if err != nil {
			return nil, err
		}
	}
	return &state, nil
}

func (s *State) GetSize() int64 {
	return s.downloadState.TotalSize
}

func (s *State) GetTotalChunks() int {
	return s.downloadState.TotalChunks
}

func (s *State) Reset() error {
	s.mu.Lock()
	for i := range s.downloadState.DownloadedChunks {
		s.downloadState.DownloadedChunks[i] = false
	}
	s.mu.Unlock()
	return s.Save()
}

func (s *State) rewrite(url string, chunkSize int, size, totalChunks int64) error {
	s.downloadState = DownloadState{
		URL:              url,
		ChunkSize:        chunkSize,
		TotalChunks:      int(totalChunks),
		TotalSize:        size,
		DownloadedChunks: make([]bool, totalChunks),
	}
	err := s.Save()
	if err != nil {
		return err
	}
	return nil
}

func (s *State) Load() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, err := os.Stat(s.progressPath)
	if err != nil {
		return err
	}
	data, err := os.ReadFile(s.progressPath)
	if err != nil {
		return err
	}
	return json.Unmarshal(data, &s.downloadState)
}

func (s *State) Save() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	data, err := json.MarshalIndent(s.downloadState, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(s.progressPath, data, 0o644)
}

func (s *State) MarkState(chunk int) error {
	s.mu.Lock()
	if chunk < 0 || chunk >= len(s.downloadState.DownloadedChunks) {
		s.mu.Unlock()
		return fmt.Errorf("chunk index %d out of range [0,%d)", chunk, len(s.downloadState.DownloadedChunks))
	}
	if !s.downloadState.DownloadedChunks[chunk] {
		s.downloadState.DownloadedChunks[chunk] = true
	} else {
		s.mu.Unlock()
		return nil
	}
	s.mu.Unlock()
	return s.Save()
}

func (s *State) GetCountLoadedChunks() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	count := 0
	for _, v := range s.downloadState.DownloadedChunks {
		if v {
			count++
		}
	}
	return count
}

func (s *State) GetState(chunk int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if chunk >= len(s.downloadState.DownloadedChunks) || chunk < 0 {
		return false
	}
	return s.downloadState.DownloadedChunks[chunk]
}
