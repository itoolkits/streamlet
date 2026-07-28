package mysql

import (
	"context"
	"database/sql"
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

func (c *Coordinator) Heartbeat(ctx context.Context, id string) error {
	if c.DB == nil {
		return sql.ErrConnDone
	}
	query := fmt.Sprintf(`UPDATE %s SET updated_at = ?, status = 'online' WHERE id = ?`, c.table())
	res, err := c.DB.ExecContext(ctx, query, time.Now().Unix(), id)
	if err != nil {
		return err
	}
	// An UPDATE that matched nothing is not a success: the row was deleted, so
	// the caller has to re-register rather than assume it is still visible. Not
	// every driver reports RowsAffected, and a silent nil there is better than
	// failing a heartbeat that probably worked.
	if affected, err := res.RowsAffected(); err == nil && affected == 0 {
		return cluster.ErrNotRegistered
	}
	return nil
}

// RegistrationTTL reports the window Instances treats a row as online for.
func (c *Coordinator) RegistrationTTL() time.Duration { return c.TTL }

func (c *Coordinator) Unregister(ctx context.Context, id string) error {
	if c.DB == nil {
		return sql.ErrConnDone
	}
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
