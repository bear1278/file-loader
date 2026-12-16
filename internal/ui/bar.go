package ui

import (
	"github.com/vbauerster/mpb/v8"
	"github.com/vbauerster/mpb/v8/decor"
)

type Progress struct {
	Bar       *mpb.Bar
	ChunkSize int
}

func NewProgress(size int64, filename string, chunkSize int) *Progress {
	progress := mpb.New()
	bar := progress.AddBar(size,
		mpb.PrependDecorators(decor.Name(filename)),
		mpb.PrependDecorators(decor.Percentage()),
	)
	return &Progress{Bar: bar, ChunkSize: chunkSize}
}

func (p *Progress) Init(loaded int) {
	p.Bar.IncrBy(loaded * p.ChunkSize)
}

func (p *Progress) Increment() {
	p.Bar.IncrBy(p.ChunkSize)
}

func (p *Progress) Abort() {
	p.Bar.Abort(true)
}

func (p *Progress) Wait() {
	p.Bar.Wait()
}
