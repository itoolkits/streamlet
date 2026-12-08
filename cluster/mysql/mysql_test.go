package mysql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"io"
	"strings"
	"sync"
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

// TestHeartbeatAsksBeforeReportingTheRowGone pins K-8: zero rows affected is not
// proof the row is gone, because a driver that reports "matched but unchanged"
// answers the same way for a perfectly healthy instance.
func TestHeartbeatAsksBeforeReportingTheRowGone(t *testing.T) {
	db := newFakeDB()
	db.affected = 0 // "matched but unchanged", or a driver that reports nothing
	db.rows["a"] = "online"

	coordinator := NewCoordinator(db.open(t), "instances", time.Minute)
	if err := coordinator.Heartbeat(context.Background(), "a"); err != nil {
		t.Fatalf("Heartbeat() = %v, want nil for a row that is still there", err)
	}
	if !db.sawSelect {
		t.Fatal("Heartbeat reported success without checking whether the row exists")
	}
	if got := db.lastSelect(); !strings.Contains(got, "status = 'online'") {
		t.Fatalf("existence SELECT = %q, want it to only accept an online row", got)
	}
}

// TestHeartbeatReportsARowThatIsReallyGone is the other half of K-8.
func TestHeartbeatReportsARowThatIsReallyGone(t *testing.T) {
	db := newFakeDB()
	db.affected = 0

	coordinator := NewCoordinator(db.open(t), "instances", time.Minute)
	if err := coordinator.Heartbeat(context.Background(), "gone"); !errors.Is(err, cluster.ErrNotRegistered) {
		t.Fatalf("Heartbeat() = %v, want cluster.ErrNotRegistered", err)
	}
}

// TestHeartbeatDoesNotResurrectAnUnregisteredRow pins K-9: Unregister leaves the
// row behind as offline, so a heartbeat that lands afterwards must not flip it
// back to online.
func TestHeartbeatDoesNotResurrectAnUnregisteredRow(t *testing.T) {
	db := newFakeDB()
	db.rows["a"] = "offline"
	db.affected = 0 // the UPDATE no longer matches an offline row

	coordinator := NewCoordinator(db.open(t), "instances", time.Minute)
	if err := coordinator.Heartbeat(context.Background(), "a"); !errors.Is(err, cluster.ErrNotRegistered) {
		t.Fatalf("Heartbeat() = %v, want cluster.ErrNotRegistered for an unregistered row", err)
	}
	update := db.lastExec()
	if !strings.Contains(update, "status = 'online'") || !strings.Contains(update, "AND status = 'online'") {
		t.Fatalf("heartbeat UPDATE = %q, want it restricted to rows that are still online", update)
	}
}

// TestHeartbeatSkipsTheExistenceCheckWhenTheUpdateMatched keeps the extra SELECT
// off the path a healthy heartbeat takes.
func TestHeartbeatSkipsTheExistenceCheckWhenTheUpdateMatched(t *testing.T) {
	db := newFakeDB()
	db.affected = 1
	db.rows["a"] = "online"

	coordinator := NewCoordinator(db.open(t), "instances", time.Minute)
	if err := coordinator.Heartbeat(context.Background(), "a"); err != nil {
		t.Fatalf("Heartbeat() = %v", err)
	}
	if db.sawSelect {
		t.Fatal("Heartbeat ran an existence SELECT even though the UPDATE matched a row")
	}
}

// TestUnregisterIsIdempotent covers a Close that runs twice, or after the row was
// already collected.
func TestUnregisterIsIdempotent(t *testing.T) {
	db := newFakeDB()
	coordinator := NewCoordinator(db.open(t), "instances", time.Minute)
	if err := coordinator.Unregister(context.Background(), "a"); err != nil {
		t.Fatalf("first unregister: %v", err)
	}
	if err := coordinator.Unregister(context.Background(), "a"); err != nil {
		t.Fatalf("second unregister: %v", err)
	}
	if got := db.lastExec(); !strings.Contains(got, "status = 'offline'") {
		t.Fatalf("unregister UPDATE = %q, want it to take the row offline", got)
	}
}

// fakeDB is a minimal database/sql driver: it records the statements the
// coordinator issues and answers them from a script, which is enough to pin the
// SQL a heartbeat and an unregister are built from without a live MySQL.
type fakeDB struct {
	mu        sync.Mutex
	rows      map[string]string // id -> status, for the existence SELECT
	affected  int64             // what every UPDATE reports as rows affected
	execs     []string
	selects   []string
	sawSelect bool
}

func newFakeDB() *fakeDB {
	return &fakeDB{rows: make(map[string]string), affected: 1}
}

func (f *fakeDB) open(t *testing.T) *sql.DB {
	t.Helper()
	db := sql.OpenDB(fakeConnector{conn: &fakeConn{db: f}})
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func (f *fakeDB) lastExec() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.execs) == 0 {
		return ""
	}
	return f.execs[len(f.execs)-1]
}

func (f *fakeDB) lastSelect() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.selects) == 0 {
		return ""
	}
	return f.selects[len(f.selects)-1]
}

type fakeConnector struct{ conn *fakeConn }

func (c fakeConnector) Connect(context.Context) (driver.Conn, error) { return c.conn, nil }
func (c fakeConnector) Driver() driver.Driver                        { return fakeDriver{} }

type fakeDriver struct{}

func (fakeDriver) Open(string) (driver.Conn, error) { return nil, errors.New("use the connector") }

type fakeConn struct{ db *fakeDB }

func (c *fakeConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not supported by the fake")
}
func (c *fakeConn) Close() error { return nil }
func (c *fakeConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions are not supported by the fake")
}

func (c *fakeConn) ExecContext(_ context.Context, query string, _ []driver.NamedValue) (driver.Result, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.execs = append(c.db.execs, query)
	return driver.RowsAffected(c.db.affected), nil
}

func (c *fakeConn) QueryContext(_ context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.db.mu.Lock()
	defer c.db.mu.Unlock()
	c.db.sawSelect = true
	c.db.selects = append(c.db.selects, query)
	id := ""
	if len(args) > 0 {
		if value, ok := args[0].Value.(string); ok {
			id = value
		}
	}
	// The existence check only accepts a row that is still online, which is what
	// tells a heartbeat "your registration is still there". Honour that clause so
	// a test that asserts on it cannot pass against a looser query.
	if status, ok := c.db.rows[id]; ok && status == "online" {
		return &fakeRows{rows: [][]driver.Value{{int64(1)}}}, nil
	}
	return &fakeRows{}, nil
}

type fakeRows struct {
	rows [][]driver.Value
	next int
}

func (r *fakeRows) Columns() []string { return []string{"1"} }
func (r *fakeRows) Close() error      { return nil }
func (r *fakeRows) Next(dest []driver.Value) error {
	if r.next >= len(r.rows) {
		return io.EOF
	}
	copy(dest, r.rows[r.next])
	r.next++
	return nil
}
