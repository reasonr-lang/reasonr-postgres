package postgres

import (
	"errors"
	"io"
	"net"
	"strings"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/reasonr-lang/reasonr-engine/port"
)

func init() { port.RegisterUnavailable(unavailable) }

// unavailable recognises PostgreSQL unavailable for now (port.ErrUnavailable,
// compiler plan 0046): no server to connect to, or one shutting down,
// starting, a replica refusing writes — the moments of a switchover or a
// restart — a connection lost on the way, the connections all taken. A
// refused password or a missing database is a fault, not a moment.
func unavailable(err error) bool {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch {
		case strings.HasPrefix(pe.Code, "08"), // connection exception
			pe.Code == "57P01", pe.Code == "57P02", pe.Code == "57P03", // shutting down, crashed, starting
			pe.Code == "25006", // a read-only transaction: a replica, a demoted primary
			pe.Code == "53300": // too many connections
			return true
		}
		return false
	}
	var ce *pgconn.ConnectError
	var ne net.Error
	return errors.As(err, &ce) || errors.As(err, &ne) || errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, io.EOF) || errors.Is(err, pgconn.ErrConnClosed)
}
