package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/itoolkits/streamlet/cluster"
	clustermysql "github.com/itoolkits/streamlet/cluster/mysql"
	"github.com/itoolkits/streamlet/internal/safeurl"
	prommetrics "github.com/itoolkits/streamlet/metrics/prometheus"
)

type config struct {
	HTTPAddr          string
	AuthToken         string
	TrustedOrigins    string
	MySQLDSN          string
	TablePrefix       string
	CoordinatorTable  string
	WorkerID          string
	WorkerService     string
	WorkerAddr        string
	WorkerRPCAddr     string
	DorisAllowedHosts string
	DorisDenyPrivate  bool
}

func main() {
	cfg := parseConfig()
	dorisURLPolicy = safeurl.Policy{
		AllowedHosts: splitList(cfg.DorisAllowedHosts),
		AllowPrivate: !cfg.DorisDenyPrivate,
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	repo, db, err := openRepository(ctx, cfg)
	if err != nil {
		log.Fatal(err)
	}
	if db != nil {
		defer db.Close()
	}
	if err := repo.Init(ctx); err != nil {
		log.Fatal(err)
	}
	var registration *cluster.Registration
	if db != nil && cfg.WorkerID != "" {
		reg, err := registerWorker(ctx, db, cfg)
		if err != nil {
			log.Fatal(err)
		}
		registration = reg
	}

	engine := NewEngine(repo, nil, nil)
	if err := requireAuthOffLoopback(cfg); err != nil {
		log.Fatal(err)
	}
	app := NewApp(repo, engine,
		WithSecurity(SecurityOptions{
			AuthToken:      cfg.AuthToken,
			TrustedOrigins: splitList(cfg.TrustedOrigins),
			Logger:         log.Default(),
		}),
		WithReadinessCheck(func(ctx context.Context) error {
			if db != nil {
				return db.PingContext(ctx)
			}
			if engine != nil && engine.isClosed() {
				return ErrEngineClosed
			}
			return nil
		}),
		WithMetricsHandler(prommetrics.NewMultiHandler(engine)),
	)
	server := &http.Server{
		Addr:              cfg.HTTPAddr,
		Handler:           app.Routes(),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      60 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// Stop serving first so no request can start a new pipeline, then drain the
		// running ones so their sinks reach the flush hook.
		_ = server.Shutdown(shutdownCtx)
		if err := engine.Shutdown(shutdownCtx); err != nil {
			log.Printf("engine shutdown: %v", err)
		}
		// Deregister last: peers should stop seeing this worker only after it has
		// actually stopped serving. Leaving the row behind would keep them routing
		// to a dead address until the TTL expires.
		if registration != nil {
			if err := registration.Close(); err != nil {
				log.Printf("worker deregister: %v", err)
			}
		}
	}()
	log.Printf("streamlet web listening on http://%s", displayAddr(cfg.HTTPAddr))
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		// Nothing is serving, so tear the pipelines down on this path too instead of
		// letting log.Fatal skip every deferred cleanup.
		stop()
		<-drained
		log.Fatal(err)
	}
	// ListenAndServe returns as soon as Shutdown starts; wait for the drain so the
	// process does not exit with pipelines still running.
	<-drained
}

func parseConfig() config {
	cfg := config{}
	flag.StringVar(&cfg.HTTPAddr, "http", envString("STREAMLET_WEB_HTTP", "127.0.0.1:8080"), "HTTP listen address")
	flag.StringVar(&cfg.AuthToken, "auth-token", envString("STREAMLET_WEB_AUTH_TOKEN", ""), "bearer token required on every request; mandatory when not bound to loopback")
	flag.StringVar(&cfg.TrustedOrigins, "trusted-origins", envString("STREAMLET_WEB_TRUSTED_ORIGINS", ""), "comma-separated origins allowed to send state-changing requests")
	flag.StringVar(&cfg.MySQLDSN, "mysql-dsn", envString("STREAMLET_WEB_MYSQL_DSN", ""), "MySQL DSN for metadata and coordination")
	flag.StringVar(&cfg.TablePrefix, "table-prefix", envString("STREAMLET_WEB_TABLE_PREFIX", "streamlet_web"), "metadata table prefix")
	flag.StringVar(&cfg.CoordinatorTable, "coordinator-table", envString("STREAMLET_WEB_COORDINATOR_TABLE", "streamlet_instances"), "MySQL coordinator table")
	flag.StringVar(&cfg.WorkerID, "worker-id", envString("STREAMLET_WEB_WORKER_ID", ""), "optional cluster worker id to register")
	flag.StringVar(&cfg.WorkerService, "worker-service", envString("STREAMLET_WEB_WORKER_SERVICE", "metrics"), "worker service name")
	flag.StringVar(&cfg.WorkerAddr, "worker-addr", envString("STREAMLET_WEB_WORKER_ADDR", ""), "worker HTTP address")
	flag.StringVar(&cfg.WorkerRPCAddr, "worker-rpc-addr", envString("STREAMLET_WEB_WORKER_RPC_ADDR", ""), "worker RPC address")
	flag.StringVar(&cfg.DorisAllowedHosts, "doris-allowed-hosts", envString("STREAMLET_WEB_DORIS_ALLOWED_HOSTS", ""), "comma-separated hosts or CIDRs a cluster may use as Doris FE, including loopback and link-local addresses that are refused by default")
	flag.BoolVar(&cfg.DorisDenyPrivate, "doris-deny-private", envBool("STREAMLET_WEB_DORIS_DENY_PRIVATE", false), "also refuse private-network Doris FE addresses; they are allowed by default because the FE normally lives on one")
	flag.Parse()
	return cfg
}

func openRepository(ctx context.Context, cfg config) (Repository, *sql.DB, error) {
	if strings.TrimSpace(cfg.MySQLDSN) == "" {
		return NewMemoryRepository(), nil, nil
	}
	db, err := sql.Open("mysql", cfg.MySQLDSN)
	if err != nil {
		return nil, nil, err
	}
	clustermysql.TunePool(db)
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return NewMySQLRepository(db, cfg.TablePrefix), db, nil
}

// registerWorker keeps this process visible in the coordinator for as long as it
// runs. A bare Register would be collected once the row aged past the TTL, which
// silently took the worker out of distributed routing while it was still healthy.
func registerWorker(ctx context.Context, db *sql.DB, cfg config) (*cluster.Registration, error) {
	coordinator := clustermysql.NewCoordinator(db, cfg.CoordinatorTable, 30*time.Second)
	return cluster.Register(ctx, coordinator, cluster.ServiceInstance{
		ID:      cfg.WorkerID,
		Service: cfg.WorkerService,
		Address: cfg.WorkerAddr,
		RPCAddr: cfg.WorkerRPCAddr,
		Labels:  map[string]string{"app": "streamlet-web"},
	}, cluster.WithHeartbeatErrorHandler(func(err error) {
		log.Printf("worker heartbeat: %v", err)
	}))
}

func envString(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func envBool(key string, fallback bool) bool {
	value := strings.TrimSpace(os.Getenv(key))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseBool(value)
	if err != nil {
		return fallback
	}
	return parsed
}

func splitList(value string) []string {
	var out []string
	for part := range strings.SplitSeq(value, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

// requireAuthOffLoopback refuses to expose the API to the network without a
// token: every mutating endpoint drives a live Kafka consumer and Doris writer,
// so an open listener on 0.0.0.0 is a remote control for the data pipeline.
func requireAuthOffLoopback(cfg config) error {
	if cfg.AuthToken != "" || isLoopbackAddr(cfg.HTTPAddr) {
		return nil
	}
	return fmt.Errorf("refusing to listen on %q without -auth-token: bind 127.0.0.1 or set STREAMLET_WEB_AUTH_TOKEN", cfg.HTTPAddr)
}

func isLoopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(strings.TrimSpace(addr))
	if err != nil {
		// A bare ":8080" style value listens on every interface.
		return false
	}
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func displayAddr(addr string) string {
	if strings.HasPrefix(addr, ":") {
		return "127.0.0.1" + addr
	}
	if addr == "" {
		return "127.0.0.1:8080"
	}
	return addr
}
