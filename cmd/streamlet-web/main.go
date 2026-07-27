package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/itoolkits/streamlet/cluster"
	clustermysql "github.com/itoolkits/streamlet/cluster/mysql"
)

type config struct {
	HTTPAddr         string
	MySQLDSN         string
	TablePrefix      string
	CoordinatorTable string
	WorkerID         string
	WorkerService    string
	WorkerAddr       string
	WorkerRPCAddr    string
}

func main() {
	cfg := parseConfig()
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
	if db != nil && cfg.WorkerID != "" {
		if err := registerWorker(ctx, db, cfg); err != nil {
			log.Fatal(err)
		}
	}

	engine := NewEngine(repo, nil, nil)
	app := NewApp(repo, engine)
	server := &http.Server{Addr: cfg.HTTPAddr, Handler: app.Routes(), ReadHeaderTimeout: 5 * time.Second}

	go func() {
		<-ctx.Done()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()
	log.Printf("streamlet web listening on http://%s", displayAddr(cfg.HTTPAddr))
	if err := server.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}

func parseConfig() config {
	cfg := config{}
	flag.StringVar(&cfg.HTTPAddr, "http", envString("STREAMLET_WEB_HTTP", ":8080"), "HTTP listen address")
	flag.StringVar(&cfg.MySQLDSN, "mysql-dsn", envString("STREAMLET_WEB_MYSQL_DSN", ""), "MySQL DSN for metadata and coordination")
	flag.StringVar(&cfg.TablePrefix, "table-prefix", envString("STREAMLET_WEB_TABLE_PREFIX", "streamlet_web"), "metadata table prefix")
	flag.StringVar(&cfg.CoordinatorTable, "coordinator-table", envString("STREAMLET_WEB_COORDINATOR_TABLE", "streamlet_instances"), "MySQL coordinator table")
	flag.StringVar(&cfg.WorkerID, "worker-id", envString("STREAMLET_WEB_WORKER_ID", ""), "optional cluster worker id to register")
	flag.StringVar(&cfg.WorkerService, "worker-service", envString("STREAMLET_WEB_WORKER_SERVICE", "metrics"), "worker service name")
	flag.StringVar(&cfg.WorkerAddr, "worker-addr", envString("STREAMLET_WEB_WORKER_ADDR", ""), "worker HTTP address")
	flag.StringVar(&cfg.WorkerRPCAddr, "worker-rpc-addr", envString("STREAMLET_WEB_WORKER_RPC_ADDR", ""), "worker RPC address")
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
	pingCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, nil, err
	}
	return NewMySQLRepository(db, cfg.TablePrefix), db, nil
}

func registerWorker(ctx context.Context, db *sql.DB, cfg config) error {
	coordinator := clustermysql.NewCoordinator(db, cfg.CoordinatorTable, 30*time.Second)
	return coordinator.Register(ctx, cluster.ServiceInstance{
		ID:      cfg.WorkerID,
		Service: cfg.WorkerService,
		Address: cfg.WorkerAddr,
		RPCAddr: cfg.WorkerRPCAddr,
		Labels:  map[string]string{"app": "streamlet-web"},
	})
}

func envString(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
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
