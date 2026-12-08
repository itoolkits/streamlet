package tail

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	streamlet "github.com/itoolkits/streamlet"
)

func TestSourceReadsExistingLines(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.log")
	if err := os.WriteFile(path, []byte("one\ntwo\n"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	source := NewSource("tail", &SourceConfig{Paths: []string{path}})
	var got []Line
	err := source.Run(context.Background(), func(record streamlet.Record) error {
		line, ok := record.Value.(Line)
		if !ok {
			t.Fatalf("value type = %T", record.Value)
		}
		got = append(got, line)
		return nil
	})
	if err != nil {
		t.Fatalf("run source: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("lines = %d, want 2", len(got))
	}
	if got[0].Line != "one" || got[1].Line != "two" {
		t.Fatalf("lines = %+v", got)
	}
	if got[0].FileName != path {
		t.Fatalf("file name = %q, want %q", got[0].FileName, path)
	}
}

func TestSourceContinuesAfterDeleteAndRecreate(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.log")
	if err := os.WriteFile(path, []byte("one\n"), 0o600); err != nil {
		t.Fatalf("write initial file: %v", err)
	}
	records, stop := runTailSource(t, path)
	defer stop()
	expectLine(t, records, "one")

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove file: %v", err)
	}
	if err := os.WriteFile(path, []byte("two\n"), 0o600); err != nil {
		t.Fatalf("recreate file: %v", err)
	}
	expectLine(t, records, "two")
}

func TestSourceContinuesAfterRenameAndRecreate(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input.log")
	if err := os.WriteFile(path, []byte("one\n"), 0o600); err != nil {
		t.Fatalf("write initial file: %v", err)
	}
	records, stop := runTailSource(t, path)
	defer stop()
	expectLine(t, records, "one")

	rotated := filepath.Join(dir, "input.log.1")
	if err := os.Rename(path, rotated); err != nil {
		t.Fatalf("rename file: %v", err)
	}
	if err := os.WriteFile(path, []byte("two\n"), 0o600); err != nil {
		t.Fatalf("recreate file: %v", err)
	}
	expectLine(t, records, "two")
}

func TestDirSourceDiscoversFiles(t *testing.T) {
	dir := t.TempDir()
	source := NewDirSource("tail-dir", &DirSourceConfig{Dirs: []string{dir}, Pattern: "*.log", PollInterval: 20 * time.Millisecond})

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	records := make(chan streamlet.Record, 1)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()

	path := filepath.Join(dir, "created.log")
	if err := os.WriteFile(path, []byte("created\n"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}

	select {
	case record := <-records:
		line, ok := record.Value.(Line)
		if !ok {
			t.Fatalf("value type = %T", record.Value)
		}
		if got, want := line.Line, "created"; got != want {
			t.Fatalf("line = %q, want %q", got, want)
		}
		if record.Meta["connector"] != "tail" {
			t.Fatalf("connector meta = %q", record.Meta["connector"])
		}
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for discovered file")
	}

	cancel()
	select {
	case err := <-errs:
		if err != nil && !errors.Is(err, context.Canceled) {
			t.Fatalf("source returned: %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("source did not stop")
	}
}

func runTailSource(t *testing.T, path string) (<-chan streamlet.Record, func()) {
	t.Helper()
	source := NewSource("tail", &SourceConfig{Paths: []string{path}, Follow: true, PollInterval: 10 * time.Millisecond})
	ctx, cancel := context.WithCancel(context.Background())
	records := make(chan streamlet.Record, 8)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()
	stop := func() {
		cancel()
		select {
		case err := <-errs:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Fatalf("source returned: %v", err)
			}
		case <-time.After(time.Second):
			t.Fatal("source did not stop")
		}
	}
	return records, stop
}

func expectLine(t *testing.T, records <-chan streamlet.Record, want string) {
	t.Helper()
	select {
	case record := <-records:
		line, ok := record.Value.(Line)
		if !ok {
			t.Fatalf("value type = %T", record.Value)
		}
		if line.Line != want {
			t.Fatalf("line = %q, want %q", line.Line, want)
		}
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for line %q", want)
	}
}

// TestSourceHoldsPartialLineUntilNewline pins C-7: a tailer that catches the
// writer mid-line must not hand downstream half a record.
func TestSourceHoldsPartialLineUntilNewline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.log")
	if err := os.WriteFile(path, []byte("one"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	records, stop := runTailSource(t, path)
	defer stop()

	select {
	case record := <-records:
		t.Fatalf("emitted a half-written line: %+v", record)
	case <-time.After(150 * time.Millisecond):
	}

	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open for append: %v", err)
	}
	if _, err := file.WriteString("two\n"); err != nil {
		t.Fatalf("append: %v", err)
	}
	_ = file.Close()

	expectLine(t, records, "onetwo")
}

// TestSourceEmitsTrailingPartialLineWhenNotFollowing is the other half of C-7:
// when nothing more can arrive, the held partial is flushed instead of dropped.
func TestSourceEmitsTrailingPartialLineWhenNotFollowing(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.log")
	if err := os.WriteFile(path, []byte("one\ntwo"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	source := NewSource("tail", &SourceConfig{Paths: []string{path}})
	var got []string
	if err := source.Run(context.Background(), func(record streamlet.Record) error {
		got = append(got, record.Value.(Line).Line)
		return nil
	}); err != nil {
		t.Fatalf("run source: %v", err)
	}
	if len(got) != 2 || got[0] != "one" || got[1] != "two" {
		t.Fatalf("lines = %+v, want [one two]", got)
	}
}

// TestSourceReopensTruncatedFile pins C-8: copytruncate keeps the inode, so the
// tailer has to notice that the file is now shorter than what it already read.
func TestSourceReopensTruncatedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "input.log")
	if err := os.WriteFile(path, []byte("aaaa\nbbbb\n"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	records, stop := runTailSource(t, path)
	defer stop()
	expectLine(t, records, "aaaa")
	expectLine(t, records, "bbbb")

	if err := os.WriteFile(path, []byte("cccc\n"), 0o600); err != nil {
		t.Fatalf("truncate and rewrite: %v", err)
	}
	expectLine(t, records, "cccc")
}

// TestSourceDrainsOldFileBeforeSwitching pins C-9: lines appended just before
// the rename are still on the old descriptor and must be read before it is
// dropped.
func TestSourceDrainsOldFileBeforeSwitching(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "input.log")
	if err := os.WriteFile(path, []byte("one\n"), 0o600); err != nil {
		t.Fatalf("write initial file: %v", err)
	}
	records, stop := runTailSource(t, path)
	defer stop()
	expectLine(t, records, "one")

	file, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		t.Fatalf("open for append: %v", err)
	}
	if _, err := file.WriteString("two\n"); err != nil {
		t.Fatalf("append: %v", err)
	}
	_ = file.Close()
	if err := os.Rename(path, filepath.Join(dir, "input.log.1")); err != nil {
		t.Fatalf("rename file: %v", err)
	}
	if err := os.WriteFile(path, []byte("three\n"), 0o600); err != nil {
		t.Fatalf("recreate file: %v", err)
	}

	expectLine(t, records, "two")
	expectLine(t, records, "three")
}

// TestDiscoverSkipsVanishedFiles pins C-10: a path that disappears between the
// glob and the stat (a dangling symlink here, a rotation in production) must not
// take the whole directory source down.
func TestDiscoverSkipsVanishedFiles(t *testing.T) {
	dir := t.TempDir()
	real := filepath.Join(dir, "real.log")
	if err := os.WriteFile(real, []byte("line\n"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if err := os.Symlink(filepath.Join(dir, "missing.log"), filepath.Join(dir, "dangling.log")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	paths, err := discover([]string{dir}, "*.log")
	if err != nil {
		t.Fatalf("discover: %v", err)
	}
	if len(paths) != 1 || paths[0] != real {
		t.Fatalf("paths = %+v, want just %q", paths, real)
	}
}

// TestDirSourcePicksUpRecreatedFile pins the `seen` half of C-11: a tailer stops
// once its file is gone and the path leaves the seen set, so a file that comes
// back is discovered again.
func TestDirSourcePicksUpRecreatedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "a.log")
	if err := os.WriteFile(path, []byte("one\n"), 0o600); err != nil {
		t.Fatalf("write file: %v", err)
	}
	records, errs, stop := runDirSource(t, dir, 0)
	defer stop()
	expectLine(t, records, "one")

	if err := os.Remove(path); err != nil {
		t.Fatalf("remove file: %v", err)
	}
	// Give the tailer a few polls to notice the file is gone and exit.
	time.Sleep(150 * time.Millisecond)
	if err := os.WriteFile(path, []byte("two\n"), 0o600); err != nil {
		t.Fatalf("recreate file: %v", err)
	}
	expectLine(t, records, "two")
	select {
	case err := <-errs:
		t.Fatalf("source returned early: %v", err)
	default:
	}
}

// TestDirSourceBoundsConcurrentTailers pins the concurrency half of C-11: with
// MaxFiles set, a file beyond the bound is not tailed until a slot frees up.
func TestDirSourceBoundsConcurrentTailers(t *testing.T) {
	dir := t.TempDir()
	first := filepath.Join(dir, "a.log")
	second := filepath.Join(dir, "b.log")
	for _, path := range []string{first, second} {
		if err := os.WriteFile(path, []byte("line\n"), 0o600); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
	records, _, stop := runDirSource(t, dir, 1)
	defer stop()
	expectLine(t, records, "line")

	select {
	case record := <-records:
		t.Fatalf("second file tailed while the only slot was taken: %+v", record)
	case <-time.After(200 * time.Millisecond):
	}

	if err := os.Remove(first); err != nil {
		t.Fatalf("remove first file: %v", err)
	}
	expectLine(t, records, "line")
}

func runDirSource(t *testing.T, dir string, maxFiles int) (<-chan streamlet.Record, <-chan error, func()) {
	t.Helper()
	source := NewDirSource("tail-dir", &DirSourceConfig{
		Dirs:         []string{dir},
		Pattern:      "*.log",
		PollInterval: 10 * time.Millisecond,
		MaxFiles:     maxFiles,
	})
	ctx, cancel := context.WithCancel(context.Background())
	records := make(chan streamlet.Record, 8)
	errs := make(chan error, 1)
	go func() {
		errs <- source.Run(ctx, func(record streamlet.Record) error {
			records <- record
			return nil
		})
	}()
	stop := func() {
		cancel()
		select {
		case err := <-errs:
			if err != nil && !errors.Is(err, context.Canceled) {
				t.Fatalf("source returned: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("source did not stop")
		}
	}
	return records, errs, stop
}
