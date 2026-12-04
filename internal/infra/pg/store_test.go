package pg_test

import (
	"context"
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/awu123-create/ferry/internal/domain"
	"github.com/awu123-create/ferry/internal/infra/pg"
)

// 本文件只保留隔离库创建、销毁与公共测试辅助函数；
// 各仓储用例按生产文件一对一拆分至 endpoint_repo_test.go、outbox_repo_test.go、
// task_read_repo_test.go、task_reconcile_repo_test.go、task_replay_repo_test.go 与 task_write_repo_test.go。

const defaultTestPGDSN = "postgres://ferry:ferry@localhost:5432/ferry?sslmode=disable"

func openIsolatedStore(t *testing.T) *pg.Store {
	t.Helper()
	return setupIsolatedPG(t).store
}

// isolatedPGEnv 额外暴露底层管理连接与隔离库 DSN，供迁移往返与执行计划测试直接使用。
type isolatedPGEnv struct {
	store *pg.Store
	admin *sql.DB
	dsn   string
}

func setupIsolatedPG(t *testing.T) isolatedPGEnv {
	t.Helper()
	if testing.Short() {
		t.Skip("skipping real PostgreSQL test in -short mode")
	}

	baseDSN := strings.TrimSpace(os.Getenv("FERRY_TEST_PG_DSN"))
	if baseDSN == "" {
		baseDSN = defaultTestPGDSN
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	adminDB, err := sql.Open("pgx", baseDSN)
	if err != nil {
		t.Fatalf("open admin postgres connection: %v", err)
	}
	if err := adminDB.PingContext(ctx); err != nil {
		_ = adminDB.Close()
		t.Fatalf("connect test postgres (run `make up` first): %v", err)
	}

	dbName := fmt.Sprintf("ferry_pg_%d_%d", os.Getpid(), time.Now().UnixNano())
	if _, err := adminDB.ExecContext(ctx, "CREATE DATABASE "+dbName); err != nil {
		_ = adminDB.Close()
		t.Fatalf("create isolated test database %s: %v", dbName, err)
	}

	isolatedDSN, err := replaceDatabaseName(baseDSN, dbName)
	if err != nil {
		dropDatabase(adminDB, dbName)
		_ = adminDB.Close()
		t.Fatalf("build isolated database DSN: %v", err)
	}

	store, err := pg.Open(ctx, isolatedDSN, nil)
	if err != nil {
		dropDatabase(adminDB, dbName)
		_ = adminDB.Close()
		t.Fatalf("open isolated pg.Store: %v", err)
	}
	if err := store.RunMigrations(ctx); err != nil {
		_ = store.Close()
		dropDatabase(adminDB, dbName)
		_ = adminDB.Close()
		t.Fatalf("run migrations on %s: %v", dbName, err)
	}

	t.Cleanup(func() {
		_ = store.Close()
		dropDatabase(adminDB, dbName)
		_ = adminDB.Close()
	})
	return isolatedPGEnv{store: store, admin: adminDB, dsn: isolatedDSN}
}

func replaceDatabaseName(rawDSN, dbName string) (string, error) {
	parsed, err := url.Parse(rawDSN)
	if err != nil {
		return "", err
	}
	parsed.Path = "/" + dbName
	return parsed.String(), nil
}

func dropDatabase(adminDB *sql.DB, dbName string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _ = adminDB.ExecContext(ctx, "DROP DATABASE IF EXISTS "+dbName+" WITH (FORCE)")
}

func mustCreateTestEndpoint(t *testing.T, store *pg.Store, name string) domain.Endpoint {
	t.Helper()
	ep, err := domain.NewEndpoint(domain.NewEndpointParams{
		Name:          name,
		TargetURL:     "http://localhost:8081/webhook",
		SigningSecret: "whsec_pg_test",
	}, time.Now().UTC())
	if err != nil {
		t.Fatalf("NewEndpoint failed: %v", err)
	}
	if err := store.CreateEndpoint(context.Background(), ep); err != nil {
		t.Fatalf("CreateEndpoint failed: %v", err)
	}
	return ep
}

// assertIndexExists 校验当前库中指定名称的索引是否存在。
func assertIndexExists(t *testing.T, db *sql.DB, indexName string) bool {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var count int
	if err := db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM pg_indexes WHERE indexname = $1", indexName,
	).Scan(&count); err != nil {
		t.Fatalf("query pg_indexes for %s failed: %v", indexName, err)
	}
	return count == 1
}
