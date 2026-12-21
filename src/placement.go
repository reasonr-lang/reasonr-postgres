package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// A tenant moved between main stores (compiler plan 0047, A8): rt_fences
// holds the tenants this store refuses. Fence locks the outbox and the
// counters against writes while it sets a fence — every commit and
// sequence number running waits to end, and the ones after it wait, then
// read the fence (their statement starts after the lock) — so no unit of
// the tenant commits here after the fence.

var (
	_ port.TenantPlacement = (*Store)(nil)
	_ port.KeyTransfer     = (*Store)(nil)
)

// fenced turns a write the fence refused (no row) into TenantMoved: the
// tenant's fence, or that of a bounded context of the write (fences, their
// keys; compiler plan 0050, C5).
func (s *Store) fenced(ctx context.Context, q querier, tenant port.Tenant, fences []string, err error) error {
	if !errors.Is(err, pgx.ErrNoRows) {
		return err
	}
	var who, to string
	if qerr := q.QueryRow(ctx, "select tenant, moved_to from rt_fences where tenant = $1 or tenant = any($2::text[]) order by tenant = $1 desc limit 1",
		string(tenant), fences).Scan(&who, &to); qerr != nil {
		return errors.Join(err, qerr)
	}
	return &port.TenantMoved{Tenant: port.Tenant(who), To: to}
}

// contextFence is the fence key of a bounded context; "@" — none, which no
// fence has.
func contextFence(cx string) string { return string(port.ContextFence(cx)) }

// typeContext is the bounded context of a type's name: Billing of
// Billing.Account; "" — none.
func typeContext(typ string) string {
	if cx, _, ok := strings.Cut(typ, "."); ok {
		return cx
	}
	return ""
}

// Fence — port.TenantPlacement.
func (s *Store) Fence(ctx context.Context, tenant port.Tenant, to string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "lock table rt_outbox, rt_sequences in share mode"); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `insert into rt_fences (tenant, moved_to) values ($1, $2)
			on conflict (tenant) do update set moved_to = excluded.moved_to`, string(tenant), to)
		return err
	})
}

// Unfence — port.TenantPlacement.
func (s *Store) Unfence(ctx context.Context, tenant port.Tenant) error {
	_, err := s.pool.Exec(ctx, "delete from rt_fences where tenant = $1", string(tenant))
	return err
}

// Fenced — port.TenantPlacement.
func (s *Store) Fenced(ctx context.Context) (map[port.Tenant]string, error) {
	rows, err := s.pool.Query(ctx, "select tenant, moved_to from rt_fences")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[port.Tenant]string{}
	for rows.Next() {
		var t, to string
		if err := rows.Scan(&t, &to); err != nil {
			return nil, err
		}
		out[port.Tenant(t)] = to
	}
	return out, rows.Err()
}

// LastPosition is the outbox's last unit (port.TenantPlacement): the
// effect stream's cursors reach it, not a number a rolled back unit took.
func (s *Store) LastPosition(ctx context.Context) (port.Position, error) {
	var pos int64
	err := s.pool.QueryRow(ctx, "select coalesce(max(position), 0) from rt_outbox").Scan(&pos)
	return port.Position(pos), err
}

// RaisePositions — port.TenantPlacement.
func (s *Store) RaisePositions(ctx context.Context, after port.Position) error {
	_, err := s.pool.Exec(ctx, `select setval(pg_get_serial_sequence('rt_outbox', 'position'),
		greatest((select coalesce(max(position), 0) from rt_outbox), $1::bigint))`, int64(after))
	return err
}

// AllSubjectKeys — port.KeyTransfer.
func (s *Store) AllSubjectKeys(ctx context.Context, tenant port.Tenant) ([]port.WrappedKey, error) {
	rows, err := s.pool.Query(ctx, "select subject_type, subject, version, wrapped from rt_subject_keys where tenant = $1", string(tenant))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []port.WrappedKey
	for rows.Next() {
		var wk port.WrappedKey
		var version int64
		if err := rows.Scan(&wk.Subject.Type, &wk.Subject.ID, &version, &wk.Wrapped); err != nil {
			return nil, err
		}
		wk.Version = uint32(version)
		out = append(out, wk)
	}
	return out, rows.Err()
}

// PutKeys — port.KeyTransfer: a newer version or a tombstone of the same
// replaces the kept key.
func (s *Store) PutKeys(ctx context.Context, tenant port.Tenant, tenantKey []byte, subjects []port.WrappedKey) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if tenantKey != nil {
			if _, err := tx.Exec(ctx, "insert into rt_tenant_keys (tenant, wrapped) values ($1, $2) on conflict do nothing", string(tenant), tenantKey); err != nil {
				return err
			}
		}
		if len(subjects) == 0 {
			return nil
		}
		types, ids := make([]string, len(subjects)), make([]string, len(subjects))
		versions, wrapped := make([]int64, len(subjects)), make([][]byte, len(subjects))
		for i, k := range subjects {
			types[i], ids[i], versions[i], wrapped[i] = k.Subject.Type, k.Subject.ID, int64(k.Version), k.Wrapped
		}
		_, err := tx.Exec(ctx, `insert into rt_subject_keys (tenant, subject_type, subject, version, wrapped)
			select $1, t, s, v, w from unnest($2::text[], $3::text[], $4::bigint[], $5::bytea[]) u(t, s, v, w)
			on conflict (tenant, subject_type, subject) do update set version = excluded.version, wrapped = excluded.wrapped
			where excluded.version > rt_subject_keys.version or excluded.version = rt_subject_keys.version and excluded.wrapped is null`,
			string(tenant), types, ids, versions, wrapped)
		return err
	})
}
