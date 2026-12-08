package mysql

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/itoolkits/streamlet/cluster"
)

type Coordinator struct {
	DB    *sql.DB
	Table string
	TTL   time.Duration
}

func NewCoordinator(db *sql.DB, table string, ttl time.Duration) *Coordinator {
	if table == "" {
		table = "instances"
	}
	if ttl <= 0 {
		ttl = 30 * time.Second
	}
	return &Coordinator{DB: db, Table: table, TTL: ttl}
}

func (c *Coordinator) Register(ctx context.Context, instance cluster.ServiceInstance) error {
	if c.DB == nil {
		return sql.ErrConnDone
	}
	if instance.UpdatedAt.IsZero() {
		instance.UpdatedAt = time.Now()
	}
	labels, err := cluster.MarshalInstance(cluster.ServiceInstance{Labels: instance.Labels, Meta: instance.Meta})
	if err != nil {
		return err
	}
	query := fmt.Sprintf(`INSERT INTO %s (id, svc_name, address, rpc_addr, labels, updated_at, status) VALUES (?, ?, ?, ?, ?, ?, 'online') ON DUPLICATE KEY UPDATE svc_name = VALUES(svc_name), address = VALUES(address), rpc_addr = VALUES(rpc_addr), labels = VALUES(labels), updated_at = VALUES(updated_at), status = 'online'`, c.table())
	_, err = c.DB.ExecContext(ctx, query, instance.ID, instance.Service, instance.Address, instance.RPCAddr, string(labels), instance.UpdatedAt.Unix())
	return err
}

// Heartbeat renews a row that is still online. A row Unregister took offline is
// reported as gone rather than renewed, so a beat that lands after Close cannot
// resurrect the instance.
func (c *Coordinator) Heartbeat(ctx context.Context, id string) error {
	if c.DB == nil {
		return sql.ErrConnDone
	}
	// status = 'online' keeps a heartbeat from resurrecting a row Unregister took
	// offline: a beat that lands after Close must report the entry is gone so the
	// caller re-registers instead of quietly flipping the row back.
	query := fmt.Sprintf(`UPDATE %s SET updated_at = ?, status = 'online' WHERE id = ? AND status = 'online'`, c.table())
	res, err := c.DB.ExecContext(ctx, query, time.Now().Unix(), id)
	if err != nil {
		return err
	}
	affected, err := res.RowsAffected()
	if err != nil || affected > 0 {
		// Not every driver reports RowsAffected, and a silent nil there is better
		// than failing a heartbeat that probably worked.
		return nil
	}
	// Zero rows affected has two causes that must not be conflated: the row is
	// gone, or the row is there and this driver reports "matched but unchanged"
	// for an UPDATE (MySQL without clientFoundRows). Only the first one means the
	// caller has to re-register, so ask before saying so.
	present, err := c.exists(ctx, id)
	if err != nil {
		// The UPDATE itself succeeded, so a failed existence check must not turn a
		// heartbeat that probably worked into ErrNotRegistered and a re-register.
		return nil
	}
	if present {
		return nil
	}
	return cluster.ErrNotRegistered
}

// exists reports whether a row for id is still online, which is the only state a
// heartbeat may renew.
func (c *Coordinator) exists(ctx context.Context, id string) (bool, error) {
	query := fmt.Sprintf(`SELECT 1 FROM %s WHERE id = ? AND status = 'online'`, c.table())
	var one int
	switch err := c.DB.QueryRowContext(ctx, query, id).Scan(&one); {
	case errors.Is(err, sql.ErrNoRows):
		return false, nil
	case err != nil:
		return false, err
	}
	return true, nil
}

// RegistrationTTL reports the window Instances treats a row as online for.
func (c *Coordinator) RegistrationTTL() time.Duration { return c.TTL }

func (c *Coordinator) Unregister(ctx context.Context, id string) error {
	if c.DB == nil {
		return sql.ErrConnDone
	}
	// Offline rather than DELETE: the row is the record that this instance was
	// here, and keeping it costs nothing while Instances already filters on
	// status. A later Heartbeat cannot bring it back, because Heartbeat only
	// touches rows that are still online. Deleting nothing is not an error, so
	// Unregister stays idempotent.
	query := fmt.Sprintf(`UPDATE %s SET status = 'offline', updated_at = ? WHERE id = ?`, c.table())
	_, err := c.DB.ExecContext(ctx, query, time.Now().Unix(), id)
	return err
}

func (c *Coordinator) Instances(ctx context.Context, service string) ([]cluster.ServiceInstance, error) {
	if c.DB == nil {
		return nil, sql.ErrConnDone
	}
	minUpdatedAt := time.Now().Add(-c.TTL).Unix()
	query := fmt.Sprintf(`SELECT id, svc_name, address, rpc_addr, labels, updated_at FROM %s WHERE status = 'online' AND updated_at >= ?`, c.table())
	args := []any{minUpdatedAt}
	if service != "" {
		query += ` AND svc_name = ?`
		args = append(args, service)
	}
	query += ` ORDER BY id`
	rows, err := c.DB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	instances := make([]cluster.ServiceInstance, 0)
	for rows.Next() {
		var instance cluster.ServiceInstance
		var labels string
		var updatedAt int64
		if err := rows.Scan(&instance.ID, &instance.Service, &instance.Address, &instance.RPCAddr, &labels, &updatedAt); err != nil {
			return nil, err
		}
		if labels != "" {
			meta, err := cluster.UnmarshalInstance([]byte(labels))
			if err == nil {
				instance.Labels = meta.Labels
				instance.Meta = meta.Meta
			}
		}
		instance.UpdatedAt = time.Unix(updatedAt, 0)
		instances = append(instances, instance)
	}
	return instances, rows.Err()
}

func (c *Coordinator) table() string {
	return quoteIdent(c.Table)
}

func quoteIdent(name string) string {
	parts := strings.Split(name, ".")
	for i := range parts {
		parts[i] = "`" + strings.ReplaceAll(parts[i], "`", "``") + "`"
	}
	return strings.Join(parts, ".")
}
