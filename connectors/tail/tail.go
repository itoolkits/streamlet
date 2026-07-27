package tail

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

type Line struct {
	FileName string `json:"file_name"`
	Line     string `json:"line"`
}

type SourceConfig struct {
	Paths        []string
	Offset       int64
	Whence       int
	PollInterval time.Duration
	Follow       bool
	Key          func(Line) string
	Record       func(Line) (streamlet.Record, error)
}

type DirSourceConfig struct {
	Dirs         []string
	Pattern      string
	Offset       int64
	Whence       int
	PollInterval time.Duration
	Key          func(Line) string
	Record       func(Line) (streamlet.Record, error)
}

func NewSource(name string, cfg *SourceConfig) streamlet.Source {
	if cfg == nil {
		cfg = &SourceConfig{}
	}
	return streamlet.NewSource(name, func(ctx context.Context, emit func(streamlet.Record) error) error {
		if len(cfg.Paths) == 0 {
			return errors.New("streamlet tail: Paths is required")
		}
		poll := cfg.PollInterval
		if poll <= 0 {
			poll = 200 * time.Millisecond
		}
		return runFiles(ctx, cfg.Paths, cfg.Offset, cfg.Whence, poll, cfg.Follow, cfg.Key, cfg.Record, emit)
	})
}

func NewDirSource(name string, cfg *DirSourceConfig) streamlet.Source {
	if cfg == nil {
		cfg = &DirSourceConfig{}
	}
	return streamlet.NewSource(name, func(ctx context.Context, emit func(streamlet.Record) error) error {
		if len(cfg.Dirs) == 0 {
			return errors.New("streamlet tail: Dirs is required")
		}
		poll := cfg.PollInterval
		if poll <= 0 {
			poll = 200 * time.Millisecond
		}
		pattern := cfg.Pattern
		if pattern == "" {
			pattern = "*"
		}

		errCh := make(chan error, 1)
		var wg sync.WaitGroup
		seen := make(map[string]struct{})
		for {
			paths, err := discover(cfg.Dirs, pattern)
			if err != nil {
				return err
			}
			for _, path := range paths {
				if _, ok := seen[path]; ok {
					continue
				}
				seen[path] = struct{}{}
				wg.Add(1)
				go func(path string) {
					defer wg.Done()
					if err := runFile(ctx, path, cfg.Offset, cfg.Whence, poll, true, cfg.Key, cfg.Record, emit); err != nil && !errors.Is(err, context.Canceled) {
						trySendError(errCh, err)
					}
				}(path)
			}

			select {
			case <-ctx.Done():
				wg.Wait()
				return ctx.Err()
			case err := <-errCh:
				return err
			case <-time.After(poll):
			}
		}
	})
}

func runFiles(ctx context.Context, paths []string, offset int64, whence int, poll time.Duration, follow bool, key func(Line) string, convert func(Line) (streamlet.Record, error), emit func(streamlet.Record) error) error {
	if len(paths) == 1 {
		return runFile(ctx, paths[0], offset, whence, poll, follow, key, convert, emit)
	}
	errCh := make(chan error, len(paths))
	var wg sync.WaitGroup
	for _, path := range paths {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errCh <- runFile(ctx, path, offset, whence, poll, follow, key, convert, emit)
		}()
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	for remaining := len(paths); remaining > 0; {
		select {
		case <-ctx.Done():
			<-done
			return ctx.Err()
		case err := <-errCh:
			remaining--
			if err != nil && !errors.Is(err, context.Canceled) {
				return err
			}
		}
	}
	return nil
}

func runFile(ctx context.Context, path string, offset int64, whence int, poll time.Duration, follow bool, key func(Line) string, convert func(Line) (streamlet.Record, error), emit func(streamlet.Record) error) error {
	file, info, err := openTailFile(path, offset, whence, true)
	if err != nil {
		return err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	for {
		text, err := reader.ReadString('\n')
		if len(text) > 0 {
			line := Line{FileName: path, Line: trimLineEnd(text)}
			record, err := toRecord(line, key, convert)
			if err != nil {
				return err
			}
			if err := emit(record); err != nil {
				return err
			}
		}
		if err == nil {
			continue
		}
		if !errors.Is(err, io.EOF) {
			return err
		}
		if !follow {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(poll):
		}
		nextFile, nextInfo, changed, err := reopenIfReplaced(path, info)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		if !changed {
			continue
		}
		if err := file.Close(); err != nil {
			return err
		}
		file = nextFile
		info = nextInfo
		reader = bufio.NewReader(file)
	}
}

func openTailFile(path string, offset int64, whence int, applyOffset bool) (*os.File, os.FileInfo, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	if applyOffset && (offset != 0 || whence != 0) {
		if _, err := file.Seek(offset, whence); err != nil {
			_ = file.Close()
			return nil, nil, err
		}
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, err
	}
	return file, info, nil
}

func reopenIfReplaced(path string, info os.FileInfo) (*os.File, os.FileInfo, bool, error) {
	current, err := os.Stat(path)
	if err != nil {
		return nil, nil, false, err
	}
	if os.SameFile(info, current) {
		return nil, info, false, nil
	}
	nextFile, nextInfo, err := openTailFile(path, 0, 0, false)
	if err != nil {
		return nil, nil, false, err
	}
	return nextFile, nextInfo, true, nil
}

func discover(dirs []string, pattern string) ([]string, error) {
	var paths []string
	for _, dir := range dirs {
		matches, err := filepath.Glob(filepath.Join(dir, pattern))
		if err != nil {
			return nil, err
		}
		for _, match := range matches {
			info, err := os.Stat(match)
			if err != nil {
				return nil, err
			}
			if info.IsDir() {
				continue
			}
			paths = append(paths, match)
		}
	}
	return paths, nil
}

func toRecord(line Line, key func(Line) string, convert func(Line) (streamlet.Record, error)) (streamlet.Record, error) {
	if convert != nil {
		return convert(line)
	}
	recordKey := line.FileName
	if key != nil {
		recordKey = key(line)
	}
	record := streamlet.Data(recordKey, line)
	if record.Meta == nil {
		record.Meta = make(map[string]string)
	}
	record.Meta["file_name"] = line.FileName
	record.Meta["connector"] = "tail"
	return record, nil
}

func trimLineEnd(value string) string {
	for len(value) > 0 {
		last := value[len(value)-1]
		if last != '\n' && last != '\r' {
			break
		}
		value = value[:len(value)-1]
	}
	return value
}

func trySendError(errCh chan<- error, err error) {
	select {
	case errCh <- err:
	default:
	}
}
