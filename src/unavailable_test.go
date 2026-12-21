package postgres

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// A switchover's errors are the store unavailable for now (503 to the apps,
// which repeat); a refused password or a constraint is not.
func TestUnavailable(t *testing.T) {
	_, refused := pgconn.Connect(context.Background(), "postgres://reasonr@127.0.0.1:1/reasonr?connect_timeout=2")
	for _, c := range []struct {
		err  error
		want bool
	}{
		{refused, true},
		{fmt.Errorf("Env.Load: %w", &pgconn.PgError{Code: "57P03"}), true},
		{&pgconn.PgError{Code: "57P01"}, true},
		{&pgconn.PgError{Code: "25006"}, true},
		{&pgconn.PgError{Code: "08006"}, true},
		{pgconn.ErrConnClosed, true},
		{&pgconn.PgError{Code: "28P01"}, false},
		{&pgconn.PgError{Code: "23505"}, false},
		{errors.New("other"), false},
	} {
		if got := port.Unavailable(c.err); got != c.want {
			t.Errorf("%v: unavailable %v, want %v", c.err, got, c.want)
		}
	}
}
