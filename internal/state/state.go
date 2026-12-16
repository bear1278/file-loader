package state

import (
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

type DownloadState struct {
	URL              string `json:"url"`
	TotalSize        int64  `json:"total_size"`
	ChunkSize        int    `json:"chunk_size"`
	TotalChunks      int    `json:"total_chunks"`
	DownloadedChunks []bool `json:"downloaded_chunks"`
}

type State struct {
	progressPath  string
	downloadState DownloadState
	mu            sync.Mutex
}

func NewState(filePath, url string, chunkSize int, size, totalChunks int64) (*State, error) {
	progressPath := filePath + ".progress"
	state := State{progressPath: progressPath}
	err := state.Load()
	if os.IsNotExist(err) {
		err = state.rewrite(url, chunkSize, size, totalChunks)
		if err != nil {
			return nil, err
		}
	} else if err != nil {
		return nil, err
	} else if state.downloadState.TotalSize != size {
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
	_, err := os.Stat(s.progressPath)
	if err == nil {
		data, _ := os.ReadFile(s.progressPath)
		err = json.Unmarshal(data, &s.downloadState)
	}
	s.mu.Unlock()
	return err
}

func (s *State) Save() error {
	s.mu.Lock()
	data, _ := json.MarshalIndent(s.downloadState, "", "  ")
	err := os.WriteFile(s.progressPath, data, 0644)
	s.mu.Unlock()
	return err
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
	if int(chunk) >= len(s.downloadState.DownloadedChunks) || int(chunk) < 0 {
		return false
	}
	return s.downloadState.DownloadedChunks[chunk]
}
