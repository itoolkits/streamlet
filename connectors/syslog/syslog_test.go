package syslog

import (
	"testing"
)

func TestParse(t *testing.T) {
	record, err := Parse([]byte("<34>Oct 11 22:14:15 host app: hello"))
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if got, want := record.Meta["pri"], "34"; got != want {
		t.Fatalf("pri = %q, want %q", got, want)
	}
	if got, want := record.Value, "Oct 11 22:14:15 host app: hello"; got != want {
		t.Fatalf("value = %v, want %v", got, want)
	}
	if got, want := record.Meta["connector"], "syslog"; got != want {
		t.Fatalf("connector = %q, want %q", got, want)
	}
}
