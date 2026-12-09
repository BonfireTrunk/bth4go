//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"testing"

	"github.com/BonfireTrunk/bth4go/postgres"
	"github.com/BonfireTrunk/bth4go/spi"
	"github.com/BonfireTrunk/bth4go/storetest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

func openIntegrationPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	url := os.Getenv("BTH_POSTGRES_URL")
	if url == "" {
		t.Skip("BTH_POSTGRES_URL is not set; skipping PostgreSQL integration contract tests")
	}
	pool, err := pgxpool.New(context.Background(), url)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(context.Background()); err != nil {
		t.Fatalf("pgxpool Ping: %v", err)
	}
	return pool
}

func dropNamespace(pool *pgxpool.Pool, ns string) {
	ctx := context.Background()
	stmts := []string{
		fmt.Sprintf("DROP TABLE IF EXISTS %s_task CASCADE", ns),
		fmt.Sprintf("DROP TABLE IF EXISTS %s_schedule CASCADE", ns),
		fmt.Sprintf("DROP TABLE IF EXISTS %s_worker CASCADE", ns),
		fmt.Sprintf("DROP TABLE IF EXISTS %s_queue CASCADE", ns),
		fmt.Sprintf("DROP TABLE IF EXISTS %s_type CASCADE", ns),
		fmt.Sprintf("DROP TABLE IF EXISTS %s_meta CASCADE", ns),
		fmt.Sprintf("DROP SEQUENCE IF EXISTS %s_task_id CASCADE", ns),
		fmt.Sprintf("DROP SEQUENCE IF EXISTS %s_schedule_rev CASCADE", ns),
	}
	for _, stmt := range stmts {
		_, _ = pool.Exec(ctx, stmt)
	}
}

func TestPostgresStoreContract(t *testing.T) {
	pool := openIntegrationPool(t)

	storetest.RunStoreContract(t, storetest.StoreContractConfig{
		NewStore: func(t *testing.T, namespace string) spi.FullStore {
			t.Cleanup(func() { dropNamespace(pool, namespace) })
			s, err := postgres.NewStore(pool, namespace)
			if err != nil {
				t.Fatalf("postgres.NewStore(%q): %v", namespace, err)
			}
			return s
		},
		FillRegistry: func(t *testing.T, _ spi.FullStore, namespace string, kind storetest.RegistryKind, lastID int) {
			table := namespace + "_queue"
			if kind == storetest.RegistryType {
				table = namespace + "_type"
			}
			if _, err := pool.Exec(context.Background(),
				"SELECT setval(pg_get_serial_sequence($1, 'id'), $2)", table, lastID); err != nil {
				t.Fatalf("FillRegistry(%s): %v", table, err)
			}
		},
		CorruptStoredValue: func(t *testing.T, namespace string, taskID int64) bool {
			tag, err := pool.Exec(context.Background(),
				fmt.Sprintf("UPDATE %s_task SET headers = '{\"a\":null}'::jsonb WHERE id = $1", namespace), taskID)
			if err != nil {
				t.Fatalf("CorruptStoredValue: %v", err)
			}
			return tag.RowsAffected() > 0
		},
		WriteOtherSchemaVersion: func(t *testing.T, namespace string) bool {
			_, err := pool.Exec(context.Background(),
				fmt.Sprintf("UPDATE %s_meta SET value = $1 WHERE key = 'schema_version'", namespace),
				fmt.Sprintf("%d", postgres.SchemaVersion+1))
			if err != nil {
				t.Fatalf("WriteOtherSchemaVersion: %v", err)
			}
			return true
		},
		RemoveSchemaVersion: func(t *testing.T, namespace string) bool {
			_, err := pool.Exec(context.Background(), fmt.Sprintf("DROP TABLE %s_meta", namespace))
			if err != nil {
				t.Fatalf("RemoveSchemaVersion: %v", err)
			}
			return true
		},
	})
}

func TestPostgresRunnerContract(t *testing.T) {
	pool := openIntegrationPool(t)
	storetest.RunRunnerContract(t, storetest.RunnerContractConfig{
		NewStore: func(t *testing.T, namespace string) spi.FullStore {
			t.Cleanup(func() { dropNamespace(pool, namespace) })
			s, err := postgres.NewStore(pool, namespace)
			if err != nil {
				t.Fatalf("postgres.NewStore(%q): %v", namespace, err)
			}
			return s
		},
	})
}

func TestPostgresFaultContract(t *testing.T) {
	pool := openIntegrationPool(t)
	storetest.RunFaultContract(t, storetest.FaultContractConfig{
		NewFaulty: func(t *testing.T, namespace string) storetest.Faulty {
			t.Cleanup(func() { dropNamespace(pool, namespace) })
			plan := &storetest.FaultPlan{}
			plain, err := postgres.NewStore(pool, namespace)
			if err != nil {
				t.Fatalf("postgres.NewStore: %v", err)
			}
			faulty, err := postgres.NewStoreWithDB(&faultyPgDB{pool: pool, plan: plan}, namespace)
			if err != nil {
				t.Fatalf("postgres.NewStoreWithDB: %v", err)
			}
			return storetest.Faulty{
				Store: faulty,
				Plain: plain,
				Plan:  plan,
			}
		},
	})
}

func TestPostgresRunnerFaultContract(t *testing.T) {
	pool := openIntegrationPool(t)
	storetest.RunRunnerFaultContract(t, storetest.RunnerFaultContractConfig{
		NewFaulty: func(t *testing.T, namespace string) storetest.Faulty {
			t.Cleanup(func() { dropNamespace(pool, namespace) })
			plan := &storetest.FaultPlan{}
			plain, err := postgres.NewStore(pool, namespace)
			if err != nil {
				t.Fatalf("postgres.NewStore: %v", err)
			}
			faulty, err := postgres.NewStoreWithDB(&faultyPgDB{pool: pool, plan: plan}, namespace)
			if err != nil {
				t.Fatalf("postgres.NewStoreWithDB: %v", err)
			}
			return storetest.Faulty{
				Store: faulty,
				Plain: plain,
				Plan:  plan,
			}
		},
	})
}

var errInjectedPgFault = errors.New("injected PostgreSQL fault")

type errPgRow struct {
	err error
}

func (r errPgRow) Scan(...any) error { return r.err }

// faultyPgDB wraps *pgxpool.Pool to inject before/after faults on SQL statements and commits.
type faultyPgDB struct {
	pool *pgxpool.Pool
	plan *storetest.FaultPlan
}

var _ postgres.DB = (*faultyPgDB)(nil)

func (d *faultyPgDB) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	cut := d.plan.Reach()
	if cut == storetest.CutBefore {
		return nil, errInjectedPgFault
	}
	rows, err := d.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	if cut == storetest.CutAfter {
		rows.Close()
		return nil, errInjectedPgFault
	}
	return rows, nil
}

func (d *faultyPgDB) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	cut := d.plan.Reach()
	if cut == storetest.CutBefore {
		return errPgRow{err: errInjectedPgFault}
	}
	row := d.pool.QueryRow(ctx, sql, args...)
	if cut == storetest.CutAfter {
		// Consume the server result before returning the injected error so cut-after effects complete.
		var discard any
		_ = row.Scan(&discard)
		return errPgRow{err: errInjectedPgFault}
	}
	return row
}

func (d *faultyPgDB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	cut := d.plan.Reach()
	if cut == storetest.CutBefore {
		return pgconn.CommandTag{}, errInjectedPgFault
	}
	tag, err := d.pool.Exec(ctx, sql, args...)
	if err != nil {
		return tag, err
	}
	if cut == storetest.CutAfter {
		return pgconn.CommandTag{}, errInjectedPgFault
	}
	return tag, nil
}

func (d *faultyPgDB) Begin(ctx context.Context) (pgx.Tx, error) {
	cut := d.plan.Reach()
	if cut == storetest.CutBefore {
		return nil, errInjectedPgFault
	}
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	if cut == storetest.CutAfter {
		_ = tx.Rollback(ctx)
		return nil, errInjectedPgFault
	}
	return &faultyPgTx{Tx: tx, plan: d.plan}, nil
}

type faultyPgTx struct {
	pgx.Tx
	plan *storetest.FaultPlan
}

func (t *faultyPgTx) Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error) {
	cut := t.plan.Reach()
	if cut == storetest.CutBefore {
		_ = t.Tx.Rollback(ctx)
		return nil, errInjectedPgFault
	}
	rows, err := t.Tx.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	if cut == storetest.CutAfter {
		rows.Close()
		_ = t.Tx.Rollback(ctx)
		return nil, errInjectedPgFault
	}
	return rows, nil
}

func (t *faultyPgTx) QueryRow(ctx context.Context, sql string, args ...any) pgx.Row {
	cut := t.plan.Reach()
	if cut == storetest.CutBefore {
		_ = t.Tx.Rollback(ctx)
		return errPgRow{err: errInjectedPgFault}
	}
	row := t.Tx.QueryRow(ctx, sql, args...)
	if cut == storetest.CutAfter {
		var discard any
		_ = row.Scan(&discard)
		_ = t.Tx.Rollback(ctx)
		return errPgRow{err: errInjectedPgFault}
	}
	return row
}

func (t *faultyPgTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	cut := t.plan.Reach()
	if cut == storetest.CutBefore {
		_ = t.Tx.Rollback(ctx)
		return pgconn.CommandTag{}, errInjectedPgFault
	}
	tag, err := t.Tx.Exec(ctx, sql, args...)
	if err != nil {
		return tag, err
	}
	if cut == storetest.CutAfter {
		_ = t.Tx.Rollback(ctx)
		return pgconn.CommandTag{}, errInjectedPgFault
	}
	return tag, nil
}

func (t *faultyPgTx) Commit(ctx context.Context) error {
	cut := t.plan.Reach()
	if cut == storetest.CutBefore {
		_ = t.Tx.Rollback(ctx)
		return errInjectedPgFault
	}
	if err := t.Tx.Commit(ctx); err != nil {
		return err
	}
	if cut == storetest.CutAfter {
		return errInjectedPgFault
	}
	return nil
}
