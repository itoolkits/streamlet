package doris

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	streamlet "github.com/itoolkits/streamlet"
)

func TestSinkSendsStreamLoadRequest(t *testing.T) {
	var gotMethod string
	var gotPath string
	var gotAuthUser string
	var gotAuthPass string
	var gotFormat string
	var gotColumns string
	var gotReadJSON string
	var gotBody []byte

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotMethod = r.Method
		gotPath = r.URL.Path
		gotFormat = r.Header.Get("format")
		gotColumns = r.Header.Get("columns")
		gotReadJSON = r.Header.Get("read_json_by_line")
		gotAuthUser, gotAuthPass, _ = r.BasicAuth()
		var err error
		gotBody, err = io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read body: %v", err)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Success"}`))
	}))
	defer server.Close()

	sink := NewSink("doris", &SinkConfig{
		FEURL:    server.URL,
		Database: "demo",
		Table:    "events",
		User:     "root",
		Password: "secret",
		Columns:  "id,payload",
		Encode: func(record streamlet.Record) ([]byte, error) {
			return []byte(`{"id":1}`), nil
		},
	})
	if err := sink.Consume(context.Background(), streamlet.Data("k", "v")); err != nil {
		t.Fatalf("consume: %v", err)
	}
	if gotMethod != http.MethodPut {
		t.Fatalf("method = %s", gotMethod)
	}
	if gotPath != "/api/demo/events/_stream_load" {
		t.Fatalf("path = %s", gotPath)
	}
	if gotAuthUser != "root" || gotAuthPass != "secret" {
		t.Fatalf("auth = %s/%s", gotAuthUser, gotAuthPass)
	}
	if gotFormat != "json" || gotColumns != "id,payload" || gotReadJSON != "true" {
		t.Fatalf("headers = format:%s columns:%s read_json:%s", gotFormat, gotColumns, gotReadJSON)
	}
	if string(gotBody) != `{"id":1}` {
		t.Fatalf("body = %s", gotBody)
	}
}

func TestSinkReturnsStreamLoadError(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"Status":"Fail","Message":"bad row","ErrorURL":"http://example.invalid"}`))
	}))
	defer server.Close()

	sink := NewSink("doris", &SinkConfig{FEURL: server.URL, Database: "demo", Table: "events"})
	err := sink.Consume(context.Background(), streamlet.Data("k", "v"))
	if err == nil || err.Error() == "" {
		t.Fatal("expected error")
	}
}
