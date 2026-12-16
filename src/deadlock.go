package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

// retried repeats f while PostgreSQL makes its transaction a deadlock's
// victim, or a schema change gave up a lock after its lock_timeout (55P03): the system tables' DDL (create … if not exists takes the tables'
// locks even when they exist) meets a tenant's deletion or another
// process's start, which lock the same tables in another order.
func retried(ctx context.Context, f func() error) error {
	for i := 1; ; i++ {
		err := f()
		var pe *pgconn.PgError
		if err == nil || i == 5 || !errors.As(err, &pe) || (pe.Code != "40P01" && pe.Code != "55P03") {
			return err
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(time.Duration(i) * 20 * time.Millisecond):
		}
	}
}
