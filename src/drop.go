package postgres

import (
	"context"
	"errors"
	"strings"

	"github.com/jackc/pgx/v5"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// DropTenant deletes all the data of a tenant: entity and projection rows,
// timers, idempotency and personal data keys, the log (ephemeral test
// tenants, a tenant moved to another main store: its fence stays). Outbox
// entries stay: positions are shared by every tenant. The
// forget log stays too, as in MongoDB: it is an audit record for a replay
// after a restore from a backup (decision 13 of RFC §20).
func (s *Store) DropTenant(ctx context.Context, tenant port.Tenant) error {
	return retried(ctx, func() error { return s.dropTenant(ctx, tenant, true) })
}

// DropMoved deletes a tenant's rows of a main store it left
// (port.TenantPlacement): its fence and its analytics stay — they may be
// in this database too.
func (s *Store) DropMoved(ctx context.Context, tenant port.Tenant) error {
	return retried(ctx, func() error { return s.dropTenant(ctx, tenant, false) })
}

func (s *Store) dropTenant(ctx context.Context, tenant port.Tenant, analytics bool) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "select set_config('reasonr.tenant', $1, true)", string(tenant)); err != nil {
			return err
		}
		rows, err := tx.Query(ctx, `select table_name from information_schema.columns
			where table_schema = current_schema() and column_name = 'tenant' and table_name not in ('rt_outbox', 'rt_forget_log', 'rt_fences')`)
		if err != nil {
			return err
		}
		var tables []string
		for rows.Next() {
			var t string
			if err := rows.Scan(&t); err != nil {
				return err
			}
			tables = append(tables, t)
		}
		if err := rows.Err(); err != nil {
			return err
		}
		for _, t := range tables {
			if _, err := tx.Exec(ctx, "delete from "+pgx.Identifier{t}.Sanitize()+" where tenant = $1", string(tenant)); err != nil {
				return err
			}
		}
		if !analytics {
			return nil
		}
		// The tenant's analytics, its own schema (compiler plan 0047).
		_, err = tx.Exec(ctx, "drop schema if exists "+pgx.Identifier{analyticsSchema(tenant)}.Sanitize()+" cascade")
		return err
	})
}

var _ port.ContextDrop = (*Store)(nil)

// DropContext deletes a tenant's rows of a bounded context this main store
// held before it moved (port.ContextDrop, compiler plan 0050, C5): its
// entities' and projections' tables, its timers, counters and events. The
// context's fence stays.
func (s *Store) DropContext(ctx context.Context, tenant port.Tenant, cx string) error {
	if cx == "" {
		return errors.New("postgres: drop a context: no context")
	}
	prefix := snake(cx) + "__"
	like := strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)
	return retried(ctx, func() error {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
			if _, err := tx.Exec(ctx, "select set_config('reasonr.tenant', $1, true)", string(tenant)); err != nil {
				return err
			}
			rows, err := tx.Query(ctx, `select distinct table_name from information_schema.columns
				where table_schema = current_schema() and column_name = 'tenant' and (table_name like $1 or table_name like $2)`,
				"e_"+like.Replace(prefix)+"%", "p_"+like.Replace(prefix)+"%")
			if err != nil {
				return err
			}
			var tables []string
			for rows.Next() {
				var t string
				if err := rows.Scan(&t); err != nil {
					return err
				}
				tables = append(tables, t)
			}
			if err := rows.Err(); err != nil {
				return err
			}
			for _, t := range tables {
				if _, err := tx.Exec(ctx, "delete from "+pgx.Identifier{t}.Sanitize()+" where tenant = $1", string(tenant)); err != nil {
					return err
				}
			}
			typed := like.Replace(cx) + ".%"
			for _, q := range []string{
				"delete from rt_timers where tenant = $1 and entity_type like $2",
				"delete from rt_sequences where tenant = $1 and type like $2",
				"delete from ev_events where tenant = $1 and entity_type like $2",
				"delete from ev_history where tenant = $1 and entity_type like $2",
				"delete from ev_calls where tenant = $1 and entity_type like $2",
			} {
				if _, err := tx.Exec(ctx, q, string(tenant), typed); err != nil {
					return err
				}
			}
			return nil
		})
	})
}
