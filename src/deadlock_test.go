package postgres

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// A deadlock's victim is repeated; another error is returned at once.
func TestRetried(t *testing.T) {
	n := 0
	err := retried(context.Background(), func() error {
		if n++; n < 3 {
			return &pgconn.PgError{Code: "40P01"}
		}
		return nil
	})
	if err != nil || n != 3 {
		t.Fatalf("after two deadlocks: %v, %d calls", err, n)
	}
	n = 0
	other := errors.New("other")
	if err := retried(context.Background(), func() error { n++; return other }); err != other || n != 1 {
		t.Fatalf("another error: %v, %d calls", err, n)
	}
}
