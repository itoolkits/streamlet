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
