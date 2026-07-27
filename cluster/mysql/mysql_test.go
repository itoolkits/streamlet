package mysql

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

func TestCoordinatorReturnsErrorWhenDBMissing(t *testing.T) {
	coordinator := NewCoordinator(nil, "instances", time.Minute)
	if err := coordinator.Register(context.Background(), cluster.ServiceInstance{ID: "a", Service: "agg"}); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("register error = %v, want sql.ErrConnDone", err)
	}
	if err := coordinator.Heartbeat(context.Background(), "a"); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("heartbeat error = %v, want sql.ErrConnDone", err)
	}
	if err := coordinator.Unregister(context.Background(), "a"); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("unregister error = %v, want sql.ErrConnDone", err)
	}
	if _, err := coordinator.Instances(context.Background(), "agg"); !errors.Is(err, sql.ErrConnDone) {
		t.Fatalf("instances error = %v, want sql.ErrConnDone", err)
	}
}

func TestQuoteIdentEscapesSchemaAndTable(t *testing.T) {
	coordinator := NewCoordinator(nil, "streamlet.instances`,x", time.Minute)
	if got, want := coordinator.table(), "`streamlet`.`instances``,x`"; got != want {
		t.Fatalf("table = %q, want %q", got, want)
	}
}
