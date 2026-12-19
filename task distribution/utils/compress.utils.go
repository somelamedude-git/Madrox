package utils

import (
	"fmt"
	"os"
	"runtime"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// CompressWorkers compresses each WorkerFile into a .zst file alongside the original.
//
// Files below thresholdBytes are batched into one goroutine and compressed
// sequentially with a reused encoder. Files at or above thresholdBytes each
// get their own goroutine with concurrent block compression scaled to available
// cores divided across large files.
//
// Both groups run concurrently so total wall time approximates the largest file.
func CompressWorkers(workers []*WorkerFile, thresholdBytes int64) ([]string, error) {
	type result struct {
		idx  int
		path string
		err  error
	}

	results := make([]result, len(workers))

	var smallIdx []int
	var largeIdx []int

	for i, w := range workers {
		info, err := w.File.Stat()
		if err != nil {
			return nil, fmt.Errorf("stat worker %d: %w", i, err)
		}
		if info.Size() >= thresholdBytes {
			largeIdx = append(largeIdx, i)
		} else {
			smallIdx = append(smallIdx, i)
		}
	}

	cores := runtime.NumCPU()
	coresPerLarge := 1
	if len(largeIdx) > 0 {
		coresPerLarge = cores / len(largeIdx)
		if coresPerLarge < 1 {
			coresPerLarge = 1
		}
	}

	var wg sync.WaitGroup
	buf := make([]byte, 4*1024*1024)

	compressOne := func(idx int, enc *zstd.Encoder, outPath string) error {
		w := workers[idx]
		out, err := os.Create(outPath)
		if err != nil {
			return fmt.Errorf("creating output %d: %w", idx, err)
		}
		defer out.Close()

		enc.Reset(out)

		if _, err := w.File.Seek(0, 0); err != nil {
			return fmt.Errorf("seeking worker %d: %w", idx, err)
		}

		for {
			n, readErr := w.File.Read(buf)
			if n > 0 {
				if _, writeErr := enc.Write(buf[:n]); writeErr != nil {
					return fmt.Errorf("encoding worker %d: %w", idx, writeErr)
				}
			}
			if readErr != nil {
				break
			}
		}

		return enc.Close()
	}

	// Small files — one goroutine, sequential, reused encoder.
	if len(smallIdx) > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			enc, err := zstd.NewWriter(nil)
			if err != nil {
				results[smallIdx[0]] = result{idx: smallIdx[0], err: fmt.Errorf("creating small encoder: %w", err)}
				return
			}
			defer enc.Close()

			for _, idx := range smallIdx {
				outPath := workers[idx].File.Name() + ".zst"
				if err := compressOne(idx, enc, outPath); err != nil {
					results[idx] = result{idx: idx, err: err}
					return
				}
				results[idx] = result{idx: idx, path: outPath}
			}
		}()
	}

	// Large files — one goroutine each, concurrent block compression.
	for _, idx := range largeIdx {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			outPath := workers[idx].File.Name() + ".zst"
			enc, err := zstd.NewWriter(nil,
				zstd.WithEncoderConcurrency(coresPerLarge),
				zstd.WithZeroFrames(true),
			)
			if err != nil {
				results[idx] = result{idx: idx, err: fmt.Errorf("creating large encoder %d: %w", idx, err)}
				return
			}
			defer enc.Close()

			if err := compressOne(idx, enc, outPath); err != nil {
				results[idx] = result{idx: idx, err: err}
				return
			}
			results[idx] = result{idx: idx, path: outPath}
		}(idx)
	}

	wg.Wait()

	paths := make([]string, len(workers))
	for _, r := range results {
		if r.err != nil {
			return nil, r.err
		}
		paths[r.idx] = r.path
	}

	return paths, nil
}
