package postgres

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// The usage bits (port.UsageStore, compiler plan 0051, G6): rt_usage keeps
// a program's bits by day, and by month past the window; every process's
// flush ORs its own into them, hourly.

var _ port.UsageStore = (*Store)(nil)

// PutUsageBits — port.UsageStore.
func (s *Store) PutUsageBits(ctx context.Context, program string, day time.Time, units, bits []byte) error {
	d := day.UTC().Truncate(24 * time.Hour)
	return retried(ctx, func() error {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			if units != nil {
				if _, err := tx.Exec(ctx, `insert into rt_usage_units (program, units) values ($1, $2) on conflict do nothing`, program, units); err != nil {
					return err
				}
			}
			return orUsage(ctx, tx, program, d, false, bits)
		})
	})
}

// orUsage ORs bits into a row.
func orUsage(ctx context.Context, tx pgx.Tx, program string, day time.Time, month bool, bits []byte) error {
	var old []byte
	err := tx.QueryRow(ctx, `select bits from rt_usage where program = $1 and day = $2 and month = $3 for update`, program, day, month).Scan(&old)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	_, err = tx.Exec(ctx, `insert into rt_usage (program, day, month, bits) values ($1, $2, $3, $4)
		on conflict (program, day, month) do update set bits = excluded.bits`, program, day, month, orBits(old, bits))
	return err
}

func orBits(a, b []byte) []byte {
	out := append([]byte(nil), a...)
	if len(b) > len(out) {
		out = append(out, make([]byte, len(b)-len(out))...)
	}
	for i := range b {
		out[i] |= b[i]
	}
	return out
}

// UsageBits — port.UsageStore.
func (s *Store) UsageBits(ctx context.Context, since time.Time) ([]port.UsageRow, map[string][]byte, error) {
	rows, err := s.pool.Query(ctx, `select program, day, month, bits from rt_usage
		where (not month and day + 1 > $1::date) or (month and (day + interval '1 month')::date > $1::date)`, since.UTC())
	if err != nil {
		return nil, nil, err
	}
	var out []port.UsageRow
	for rows.Next() {
		var r port.UsageRow
		if err := rows.Scan(&r.Program, &r.Day, &r.Month, &r.Bits); err != nil {
			rows.Close()
			return nil, nil, err
		}
		out = append(out, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return nil, nil, err
	}
	units := map[string][]byte{}
	ur, err := s.pool.Query(ctx, `select program, units::text from rt_usage_units`)
	if err != nil {
		return nil, nil, err
	}
	defer ur.Close()
	for ur.Next() {
		var p, u string
		if err := ur.Scan(&p, &u); err != nil {
			return nil, nil, err
		}
		units[p] = []byte(u)
	}
	return out, units, ur.Err()
}

// MergeUsageBits — port.UsageStore.
func (s *Store) MergeUsageBits(ctx context.Context, before time.Time) error {
	return retried(ctx, func() error {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			rows, err := tx.Query(ctx, `delete from rt_usage where not month and day < $1::date returning program, day, bits`, before.UTC())
			if err != nil {
				return err
			}
			type key struct {
				program string
				month   time.Time
			}
			merged := map[key][]byte{}
			for rows.Next() {
				var p string
				var d time.Time
				var b []byte
				if err := rows.Scan(&p, &d, &b); err != nil {
					rows.Close()
					return err
				}
				k := key{p, time.Date(d.Year(), d.Month(), 1, 0, 0, 0, 0, time.UTC)}
				merged[k] = orBits(merged[k], b)
			}
			rows.Close()
			if err := rows.Err(); err != nil {
				return err
			}
			for k, b := range merged {
				if err := orUsage(ctx, tx, k.program, k.month, true, b); err != nil {
					return err
				}
			}
			return nil
		})
	})
}
