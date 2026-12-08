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
	// MaxFiles bounds how many files are tailed at the same time. A directory
	// with thousands of logs used to get one goroutine and one descriptor each.
	// <=0 uses DefaultMaxFiles.
	MaxFiles int
	Key      func(Line) string
	Record   func(Line) (streamlet.Record, error)
}

const (
	// DefaultPollInterval is how long a tailer sleeps before looking for new data.
	DefaultPollInterval = 200 * time.Millisecond
	// DefaultMaxFiles bounds the concurrent tailers of a directory source.
	DefaultMaxFiles = 16
)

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
			poll = DefaultPollInterval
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
			poll = DefaultPollInterval
		}
		pattern := cfg.Pattern
		if pattern == "" {
			pattern = "*"
		}
		maxFiles := cfg.MaxFiles
		if maxFiles <= 0 {
			maxFiles = DefaultMaxFiles
		}

		errCh := make(chan error, 1)
		var wg sync.WaitGroup
		var seenMu sync.Mutex
		seen := make(map[string]struct{})
		// sem bounds the live tailers. A slot is taken before the goroutine starts
		// and released when it exits, so the bound also holds for files that churn.
		sem := make(chan struct{}, maxFiles)
		timer := time.NewTimer(poll)
		defer timer.Stop()
		for {
			paths, err := discover(cfg.Dirs, pattern)
			if err != nil {
				return err
			}
			for _, path := range paths {
				seenMu.Lock()
				if _, ok := seen[path]; ok {
					seenMu.Unlock()
					continue
				}
				seen[path] = struct{}{}
				seenMu.Unlock()

				select {
				case sem <- struct{}{}:
				case <-ctx.Done():
					seenMu.Lock()
					delete(seen, path)
					seenMu.Unlock()
					wg.Wait()
					return ctx.Err()
				case err := <-errCh:
					return err
				}

				wg.Add(1)
				go func(path string) {
					defer wg.Done()
					defer func() { <-sem }()
					// Dropping the path here is what lets a file that was rotated
					// away and later recreated be picked up again: the tailer
					// stops once its file is gone, and discovery re-adds it.
					defer func() {
						seenMu.Lock()
						delete(seen, path)
						seenMu.Unlock()
					}()
					if err := runFile(ctx, path, cfg.Offset, cfg.Whence, poll, true, true, cfg.Key, cfg.Record, emit); err != nil && !errors.Is(err, context.Canceled) {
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
			case <-timer.C:
				timer.Reset(poll)
			}
		}
	})
}

func runFiles(ctx context.Context, paths []string, offset int64, whence int, poll time.Duration, follow bool, key func(Line) string, convert func(Line) (streamlet.Record, error), emit func(streamlet.Record) error) error {
	if len(paths) == 1 {
		return runFile(ctx, paths[0], offset, whence, poll, follow, false, key, convert, emit)
	}
	errCh := make(chan error, len(paths))
	var wg sync.WaitGroup
	for _, path := range paths {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errCh <- runFile(ctx, path, offset, whence, poll, follow, false, key, convert, emit)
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

// runFile tails one file. stopWhenMissing is what separates the two callers: an
// explicitly configured path is worth waiting for (it usually comes back after a
// rotation), while a file discovered in a directory is dropped so the directory
// scan can pick up whatever replaced it.
func runFile(ctx context.Context, path string, offset int64, whence int, poll time.Duration, follow bool, stopWhenMissing bool, key func(Line) string, convert func(Line) (streamlet.Record, error), emit func(streamlet.Record) error) error {
	file, info, pos, err := openTailFile(path, offset, whence, true)
	if err != nil {
		return err
	}
	// file is reassigned when the path is replaced, so the deferred close has to
	// read the variable, not the descriptor it held when the defer was registered.
	defer func() { _ = file.Close() }()

	emitLine := func(text string) error {
		line := Line{FileName: path, Line: trimLineEnd(text)}
		record, err := toRecord(line, key, convert)
		if err != nil {
			return err
		}
		return emit(record)
	}

	reader := bufio.NewReader(file)
	// pending holds a line whose newline has not been written yet. Emitting it at
	// EOF would hand downstream half a record every time the tailer caught the
	// writer mid-line.
	var pending string
	var read int64
	timer := time.NewTimer(poll)
	defer timer.Stop()
	for {
		text, err := reader.ReadString('\n')
		read += int64(len(text))
		if err == nil {
			full := pending + text
			pending = ""
			if err := emitLine(full); err != nil {
				return err
			}
			continue
		}
		if len(text) > 0 {
			pending += text
		}
		if !errors.Is(err, io.EOF) {
			return err
		}
		if !follow {
			// Nothing more will ever complete this line, so hand it over rather
			// than dropping it.
			if pending != "" {
				if err := emitLine(pending); err != nil {
					return err
				}
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
		}
		timer.Reset(poll)

		nextFile, nextInfo, kind, err := reopenIfReplaced(path, info, pos+read)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				if stopWhenMissing {
					return nil
				}
				continue
			}
			return err
		}
		if kind == reopenNone {
			continue
		}
		if kind == reopenReplaced {
			// Lines written between the last read and the rename are still on the
			// old descriptor. Switching now would lose them, so drain it first.
			for {
				text, err := reader.ReadString('\n')
				read += int64(len(text))
				if err == nil {
					full := pending + text
					pending = ""
					if err := emitLine(full); err != nil {
						return err
					}
					continue
				}
				if len(text) > 0 {
					pending += text
				}
				if errors.Is(err, io.EOF) {
					break
				}
				return err
			}
		}
		// The pending line will never get its newline from this descriptor: the
		// file was rotated or truncated away from under it.
		if pending != "" {
			if err := emitLine(pending); err != nil {
				return err
			}
			pending = ""
		}
		if err := file.Close(); err != nil {
			return err
		}
		file, info, pos, read = nextFile, nextInfo, 0, 0
		reader = bufio.NewReader(file)
	}
}

// openTailFile opens path and returns the descriptor, its FileInfo and the
// position the reads start from, which is what the truncation check compares the
// file size against.
func openTailFile(path string, offset int64, whence int, applyOffset bool) (*os.File, os.FileInfo, int64, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, nil, 0, err
	}
	var pos int64
	if applyOffset && (offset != 0 || whence != 0) {
		if pos, err = file.Seek(offset, whence); err != nil {
			_ = file.Close()
			return nil, nil, 0, err
		}
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, nil, 0, err
	}
	return file, info, pos, nil
}

// reopenKind says why a tailer has to switch descriptors.
type reopenKind int

const (
	// reopenNone means the path still names the file the tailer is reading.
	reopenNone reopenKind = iota
	// reopenReplaced means the path names a different file (a rename rotation).
	reopenReplaced
	// reopenTruncated means the same file got shorter than what was already read
	// (a copytruncate rotation or an in-place rewrite).
	reopenTruncated
)

// reopenIfReplaced reports whether path no longer refers to the file described by
// info, or whether that same file was truncated below pos. A truncated file is
// reopened and read from the start: the bytes that were already consumed are
// gone either way, and re-reading can duplicate a line but cannot lose one,
// whereas seeking to the new size would silently skip whatever the writer wrote
// into the truncated file.
func reopenIfReplaced(path string, info os.FileInfo, pos int64) (*os.File, os.FileInfo, reopenKind, error) {
	current, err := os.Stat(path)
	if err != nil {
		return nil, nil, reopenNone, err
	}
	kind := reopenNone
	switch {
	case !os.SameFile(info, current):
		kind = reopenReplaced
	case current.Size() < pos:
		kind = reopenTruncated
	default:
		return nil, info, reopenNone, nil
	}
	nextFile, nextInfo, _, err := openTailFile(path, 0, 0, false)
	if err != nil {
		return nil, nil, reopenNone, err
	}
	return nextFile, nextInfo, kind, nil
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
				// A file can vanish between the glob and the stat (that is what a
				// rotation looks like from here); that is not a source failure.
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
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
