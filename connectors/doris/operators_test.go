package doris

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	streamlet "github.com/itoolkits/streamlet"
)

func TestToDorisBuildsTypedSink(t *testing.T) {
	var gotBody []byte
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success"}`))
	}))
	defer server.Close()

	builder := streamlet.NewBuilder("doris-out")
	stream := streamlet.FromSlice(builder, "input", []string{"hello"}, func(value string) string { return "k" })
	ToDoris(stream, "doris", &SinkConfig{FEURL: server.URL, Database: "demo", Table: "events"})
	job, err := builder.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if len(job.Nodes()) != 2 || len(job.Edges()) != 1 {
		t.Fatalf("unexpected graph: nodes=%d edges=%d", len(job.Nodes()), len(job.Edges()))
	}
	if err := streamlet.NewRuntime(job).Run(context.Background()); err != nil {
		t.Fatalf("run: %v", err)
	}
	if string(gotBody) != "hello" {
		t.Fatalf("body = %s", gotBody)
	}
}

func TestToDorisRecordsBuildsRecordSink(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success"}`))
	}))
	defer server.Close()

	builder := streamlet.NewBuilder("doris-records")
	stream := streamlet.FromSlice(builder, "input", []streamlet.Record{streamlet.Data("k", map[string]any{"n": 1})}, func(record streamlet.Record) string { return record.Key })
	ToDorisRecords(stream, "doris", &SinkConfig{FEURL: server.URL, Database: "demo", Table: "events"})
	job, err := builder.Build()
	if err != nil {
		t.Fatalf("build: %v", err)
	}
	if len(job.Nodes()) != 2 || len(job.Edges()) != 1 {
		t.Fatalf("unexpected graph: nodes=%d edges=%d", len(job.Nodes()), len(job.Edges()))
	}
}
