package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-sql-driver/mysql"
)

type Repository interface {
	Init(ctx context.Context) error
	ListClusters(ctx context.Context) ([]ClusterConfig, error)
	GetCluster(ctx context.Context, id string) (ClusterConfig, error)
	SaveCluster(ctx context.Context, cluster ClusterConfig) (ClusterConfig, error)
	DeleteCluster(ctx context.Context, id string) error
	ListRules(ctx context.Context, clusterID string) ([]Rule, error)
	GetRule(ctx context.Context, id string) (Rule, error)
	SaveRule(ctx context.Context, rule Rule) (Rule, error)
	DeleteRule(ctx context.Context, id string) error
	ListEnabledRules(ctx context.Context, clusterID string) ([]Rule, error)
}

var ErrNotFound = errors.New("not found")

// ErrInvalid marks an error caused by the request itself, so handlers can answer
// 400 with the message while everything else stays a 500 with a generic body.
// Without the split, a MySQL dial failure was reported as "400 dial tcp
// 10.0.0.5:3306: connection refused" to any client.
var ErrInvalid = errors.New("invalid request")

// invalidf builds a client-visible validation error.
func invalidf(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrInvalid}, args...)...)
}

type MemoryRepository struct {
	mu       sync.RWMutex
	clusters map[string]ClusterConfig
	rules    map[string]Rule
	now      func() time.Time
}

func NewMemoryRepository() *MemoryRepository {
	return &MemoryRepository{clusters: make(map[string]ClusterConfig), rules: make(map[string]Rule), now: time.Now}
}

func (r *MemoryRepository) Init(ctx context.Context) error { return ctx.Err() }

func (r *MemoryRepository) ListClusters(ctx context.Context) ([]ClusterConfig, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]ClusterConfig, 0, len(r.clusters))
	for _, cluster := range r.clusters {
		out = append(out, cluster)
	}
	sortClusters(out)
	return out, nil
}

func (r *MemoryRepository) GetCluster(ctx context.Context, id string) (ClusterConfig, error) {
	if err := ctx.Err(); err != nil {
		return ClusterConfig{}, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	cluster, ok := r.clusters[id]
	if !ok {
		return ClusterConfig{}, ErrNotFound
	}
	return cluster, nil
}

func (r *MemoryRepository) SaveCluster(ctx context.Context, cluster ClusterConfig) (ClusterConfig, error) {
	if err := ctx.Err(); err != nil {
		return ClusterConfig{}, err
	}
	now := r.now()
	cluster.Normalize(now)
	if cluster.ID == "" {
		cluster.ID = newID("cluster", now)
	}
	if err := cluster.Validate(); err != nil {
		return ClusterConfig{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if existing, ok := r.clusters[cluster.ID]; ok {
		if !existing.CreatedAt.IsZero() {
			cluster.CreatedAt = existing.CreatedAt
		}
		cluster.DorisPassword = keepPassword(cluster.DorisPassword, existing.DorisPassword)
	}
	r.clusters[cluster.ID] = cluster
	return cluster, nil
}

func (r *MemoryRepository) DeleteCluster(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.clusters[id]; !ok {
		return ErrNotFound
	}
	delete(r.clusters, id)
	for ruleID, rule := range r.rules {
		if rule.ClusterID == id {
			delete(r.rules, ruleID)
		}
	}
	return nil
}

func (r *MemoryRepository) ListRules(ctx context.Context, clusterID string) ([]Rule, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Rule, 0, len(r.rules))
	for _, rule := range r.rules {
		if clusterID == "" || rule.ClusterID == clusterID {
			out = append(out, rule)
		}
	}
	sortRules(out)
	return out, nil
}

func (r *MemoryRepository) GetRule(ctx context.Context, id string) (Rule, error) {
	if err := ctx.Err(); err != nil {
		return Rule{}, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	rule, ok := r.rules[id]
	if !ok {
		return Rule{}, ErrNotFound
	}
	return rule, nil
}

func (r *MemoryRepository) SaveRule(ctx context.Context, rule Rule) (Rule, error) {
	if err := ctx.Err(); err != nil {
		return Rule{}, err
	}
	now := r.now()
	rule.Normalize(now)
	if rule.ID == "" {
		rule.ID = newID("rule", now)
	}
	if err := rule.Validate(); err != nil {
		return Rule{}, err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.clusters[rule.ClusterID]; !ok {
		return Rule{}, fmt.Errorf("cluster %q: %w", rule.ClusterID, ErrNotFound)
	}
	if existing, ok := r.rules[rule.ID]; ok && !existing.CreatedAt.IsZero() {
		rule.CreatedAt = existing.CreatedAt
	}
	r.rules[rule.ID] = rule
	return rule, nil
}

func (r *MemoryRepository) DeleteRule(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if _, ok := r.rules[id]; !ok {
		return ErrNotFound
	}
	delete(r.rules, id)
	return nil
}

func (r *MemoryRepository) ListEnabledRules(ctx context.Context, clusterID string) ([]Rule, error) {
	rules, err := r.ListRules(ctx, clusterID)
	if err != nil {
		return nil, err
	}
	out := rules[:0]
	for _, rule := range rules {
		if rule.Enabled {
			out = append(out, rule)
		}
	}
	return out, nil
}

type MySQLRepository struct {
	db     *sql.DB
	prefix string
	now    func() time.Time
}

func NewMySQLRepository(db *sql.DB, prefix string) *MySQLRepository {
	prefix = strings.TrimSpace(prefix)
	if prefix == "" {
		prefix = "streamlet_web"
	}
	return &MySQLRepository{db: db, prefix: prefix, now: time.Now}
}

func (r *MySQLRepository) Init(ctx context.Context) error {
	if r.db == nil {
		return sql.ErrConnDone
	}
	stmts := []string{
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			name VARCHAR(255) NOT NULL,
			config JSON NOT NULL,
			enabled BOOLEAN NOT NULL,
			created_at TIMESTAMP(6) NOT NULL,
			updated_at TIMESTAMP(6) NOT NULL
		)`, r.clusterTable()),
		fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %s (
			id VARCHAR(128) PRIMARY KEY,
			cluster_id VARCHAR(128) NOT NULL,
			name VARCHAR(255) NOT NULL,
			config JSON NOT NULL,
			enabled BOOLEAN NOT NULL,
			created_at TIMESTAMP(6) NOT NULL,
			updated_at TIMESTAMP(6) NOT NULL,
			INDEX idx_cluster_enabled (cluster_id, enabled)
		)`, r.ruleTable()),
	}
	for _, stmt := range stmts {
		if _, err := r.db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	// Tables created before the composite index existed keep the single-column
	// one. ListEnabledRules filters on cluster_id and enabled together, which the
	// composite index serves as a prefix range; adding it is idempotent here
	// because a duplicate key name (1061) is the "already there" answer.
	if _, err := r.db.ExecContext(ctx, fmt.Sprintf("ALTER TABLE %s ADD INDEX idx_cluster_enabled (cluster_id, enabled)", r.ruleTable())); err != nil && !isDuplicateKeyName(err) {
		return err
	}
	return nil
}

func isDuplicateKeyName(err error) bool {
	var myErr *mysql.MySQLError
	return errors.As(err, &myErr) && myErr.Number == 1061
}

func (r *MySQLRepository) ListClusters(ctx context.Context) ([]ClusterConfig, error) {
	rows, err := r.db.QueryContext(ctx, fmt.Sprintf("SELECT config FROM %s ORDER BY name, id", r.clusterTable()))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ClusterConfig
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var cluster ClusterConfig
		if err := json.Unmarshal(raw, &cluster); err != nil {
			return nil, err
		}
		out = append(out, cluster)
	}
	return out, rows.Err()
}

func (r *MySQLRepository) GetCluster(ctx context.Context, id string) (ClusterConfig, error) {
	var raw []byte
	err := r.db.QueryRowContext(ctx, fmt.Sprintf("SELECT config FROM %s WHERE id = ?", r.clusterTable()), id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return ClusterConfig{}, ErrNotFound
	}
	if err != nil {
		return ClusterConfig{}, err
	}
	var cluster ClusterConfig
	if err := json.Unmarshal(raw, &cluster); err != nil {
		return ClusterConfig{}, err
	}
	return cluster, nil
}

func (r *MySQLRepository) SaveCluster(ctx context.Context, cluster ClusterConfig) (ClusterConfig, error) {
	now := r.now()
	cluster.Normalize(now)
	if cluster.ID == "" {
		cluster.ID = newID("cluster", now)
	}
	if existing, err := r.GetCluster(ctx, cluster.ID); err == nil {
		if !existing.CreatedAt.IsZero() {
			cluster.CreatedAt = existing.CreatedAt
		}
		cluster.DorisPassword = keepPassword(cluster.DorisPassword, existing.DorisPassword)
	} else if !errors.Is(err, ErrNotFound) {
		return ClusterConfig{}, err
	}
	if err := cluster.Validate(); err != nil {
		return ClusterConfig{}, err
	}
	raw, err := json.Marshal(cluster)
	if err != nil {
		return ClusterConfig{}, err
	}
	_, err = r.db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, name, config, enabled, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE name = VALUES(name), config = VALUES(config), enabled = VALUES(enabled), updated_at = VALUES(updated_at)`, r.clusterTable()),
		cluster.ID, cluster.Name, raw, cluster.Enabled, cluster.CreatedAt, cluster.UpdatedAt)
	return cluster, err
}

func (r *MySQLRepository) DeleteCluster(ctx context.Context, id string) error {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	res, err := tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s WHERE cluster_id = ?", r.ruleTable()), id)
	if err != nil {
		return err
	}
	_ = res
	res, err = tx.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s WHERE id = ?", r.clusterTable()), id)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrNotFound
	}
	return tx.Commit()
}

func (r *MySQLRepository) ListRules(ctx context.Context, clusterID string) ([]Rule, error) {
	query := fmt.Sprintf("SELECT config FROM %s", r.ruleTable())
	args := []any{}
	if clusterID != "" {
		query += " WHERE cluster_id = ?"
		args = append(args, clusterID)
	}
	query += " ORDER BY name, id"
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Rule
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var rule Rule
		if err := json.Unmarshal(raw, &rule); err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, rows.Err()
}

func (r *MySQLRepository) GetRule(ctx context.Context, id string) (Rule, error) {
	var raw []byte
	err := r.db.QueryRowContext(ctx, fmt.Sprintf("SELECT config FROM %s WHERE id = ?", r.ruleTable()), id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return Rule{}, ErrNotFound
	}
	if err != nil {
		return Rule{}, err
	}
	var rule Rule
	if err := json.Unmarshal(raw, &rule); err != nil {
		return Rule{}, err
	}
	return rule, nil
}

func (r *MySQLRepository) SaveRule(ctx context.Context, rule Rule) (Rule, error) {
	now := r.now()
	rule.Normalize(now)
	if rule.ID == "" {
		rule.ID = newID("rule", now)
	}
	if _, err := r.GetCluster(ctx, rule.ClusterID); err != nil {
		return Rule{}, fmt.Errorf("cluster %q: %w", rule.ClusterID, err)
	}
	if existing, err := r.GetRule(ctx, rule.ID); err == nil && !existing.CreatedAt.IsZero() {
		rule.CreatedAt = existing.CreatedAt
	} else if err != nil && !errors.Is(err, ErrNotFound) {
		return Rule{}, err
	}
	if err := rule.Validate(); err != nil {
		return Rule{}, err
	}
	raw, err := json.Marshal(rule)
	if err != nil {
		return Rule{}, err
	}
	_, err = r.db.ExecContext(ctx, fmt.Sprintf(`INSERT INTO %s (id, cluster_id, name, config, enabled, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
		ON DUPLICATE KEY UPDATE cluster_id = VALUES(cluster_id), name = VALUES(name), config = VALUES(config), enabled = VALUES(enabled), updated_at = VALUES(updated_at)`, r.ruleTable()),
		rule.ID, rule.ClusterID, rule.Name, raw, rule.Enabled, rule.CreatedAt, rule.UpdatedAt)
	return rule, err
}

func (r *MySQLRepository) DeleteRule(ctx context.Context, id string) error {
	res, err := r.db.ExecContext(ctx, fmt.Sprintf("DELETE FROM %s WHERE id = ?", r.ruleTable()), id)
	if err != nil {
		return err
	}
	count, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if count == 0 {
		return ErrNotFound
	}
	return nil
}

func (r *MySQLRepository) ListEnabledRules(ctx context.Context, clusterID string) ([]Rule, error) {
	query := fmt.Sprintf("SELECT config FROM %s WHERE enabled = TRUE", r.ruleTable())
	args := []any{}
	if clusterID != "" {
		query += " AND cluster_id = ?"
		args = append(args, clusterID)
	}
	query += " ORDER BY name, id"
	rows, err := r.db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Rule
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var rule Rule
		if err := json.Unmarshal(raw, &rule); err != nil {
			return nil, err
		}
		out = append(out, rule)
	}
	return out, rows.Err()
}

func (r *MySQLRepository) clusterTable() string { return quoteIdent(r.prefix + "_clusters") }
func (r *MySQLRepository) ruleTable() string    { return quoteIdent(r.prefix + "_rules") }

func quoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

func newID(prefix string, now time.Time) string {
	return fmt.Sprintf("%s-%d", prefix, now.UnixNano())
}

// keepPassword implements the write-only password contract: an empty incoming
// value means "unchanged", because the API never hands the current one back for
// the client to echo.
func keepPassword(incoming, existing string) string {
	if incoming == "" {
		return existing
	}
	return incoming
}

func sortClusters(clusters []ClusterConfig) {
	slices.SortFunc(clusters, func(a, b ClusterConfig) int {
		if a.Name != b.Name {
			return strings.Compare(a.Name, b.Name)
		}
		return strings.Compare(a.ID, b.ID)
	})
}

func sortRules(rules []Rule) {
	slices.SortFunc(rules, func(a, b Rule) int {
		if a.Name != b.Name {
			return strings.Compare(a.Name, b.Name)
		}
		return strings.Compare(a.ID, b.ID)
	})
}
