package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// System tables: timers, the outbox, idempotency keys, sequences, personal
// data keys, schema versions, large hub notifications, external requests
// waiting to be sent.
const runtimeDDL = `
create table if not exists rt_timers (
  tenant      text   not null,
  id          uuid   not null,
  fire_at     bigint not null,          -- Unix nanoseconds
  seq         bigserial,                -- the scheduling order
  lease_until bigint,                   -- the lease of the running instance
  attempts    int    not null default 0,
  dead        text,                     -- the reason; null — alive
  entity_type text   not null,
  entity_id   jsonb  not null,
  command     text   not null,
  args        jsonb  not null,
  primary key (tenant, id)
);
create index if not exists rt_timers_due on rt_timers (fire_at, seq) where dead is null;
alter table rt_timers add column if not exists sealed jsonb; -- ciphertexts of personal arguments
alter table rt_timers add column if not exists time_offset bigint not null default 0; -- the scenario clock offset, ns: the scenario moment is fire_at + time_offset
create table if not exists rt_outbox (
  position bigserial primary key,
  tenant   text  not null,
  txid     xid8  not null,
  payload  jsonb not null
);
alter table rt_outbox add column if not exists at timestamptz not null default now(); -- written: the trim keeps the recent ones
create table if not exists rt_idempotency (
  tenant     text        not null,
  key        text        not null,
  result     jsonb       not null,
  expires_at timestamptz not null,
  primary key (tenant, key)
);
create table if not exists rt_sequences (
  tenant text   not null,
  type   text   not null,
  value  bigint not null,
  primary key (tenant, type)
);
create table if not exists rt_tenant_keys (  -- RFC §20
  tenant     text        primary key,
  wrapped    bytea       not null,      -- KMS.Wrap(the tenant key)
  created_at timestamptz not null default now()
);
create table if not exists rt_subject_keys (
  tenant       text   not null,
  subject_type text   not null,
  subject      text   not null,         -- the canonical JSON id
  version      bigint not null,
  wrapped      bytea,                   -- wrapped with the tenant key; null — destroyed by forget
  primary key (tenant, subject_type, subject)
);
create table if not exists rt_schema_versions (
  model       text        not null,
  version     bigserial,
  source_hash text        not null,
  schema      jsonb       not null,
  applied_at  timestamptz not null default now(),
  primary key (model, version)
);
-- the personal data storage of rows is brought to this version (reseal.go)
alter table rt_schema_versions add column if not exists resealed boolean not null default false;
create table if not exists rt_pending_keys (  -- key columns added on tables with rows: reasonrd migrate --finish fills them again
  model text not null,
  tbl   text not null,
  primary key (model, tbl)
);
create table if not exists rt_applied (
  tenant   text   primary key,
  position bigint not null
);
create table if not exists rt_deleted (   -- deletion marks of asynchronous projection rows (RFC §18)
  tenant  text   not null,
  type    text   not null,
  id      text   not null,                -- the canonical JSON of the identifier
  version bigint not null,                -- the deletion position
  primary key (tenant, type, id)
);
create table if not exists rt_cursors (
  consumer text   primary key,
  position bigint not null
);
create table if not exists rt_leases (
  name   text   primary key,
  holder text   not null,
  until  bigint not null               -- Unix nanoseconds
);
create table if not exists rt_dead_letters (
  consumer text        not null,
  position bigint      not null,
  item     int         not null,
  tenant   text        not null,
  reason   text        not null,
  at       timestamptz not null,
  primary key (consumer, position, item)
);
create table if not exists ev_events (   -- the event store (port.EventLog)
  tenant      text        not null,
  position    bigint      not null,
  entity      int         not null,     -- the entity number in the unit of work
  seq         int         not null,     -- the event number in the unit of work
  entity_type text        not null,
  entity_id   jsonb       not null,
  version     bigint      not null,
  name        text        not null,
  args        jsonb       not null,
  at          timestamptz not null,
  primary key (position, entity, seq)
);
create index if not exists ev_events_entity on ev_events (tenant, entity_type, entity_id, position, seq);
alter table ev_events add column if not exists sealed jsonb; -- ciphertexts of personal arguments
alter table ev_events add column if not exists by text;      -- who made the unit of work (compiler plan 0049)
create table if not exists ev_calls (    -- the call journal (port.CallLog, compiler plan 0051)
  tenant      text        not null,
  position    bigint      not null,
  kind        text        not null,     -- command, timer, reaction
  entity_type text        not null,
  entity_id   jsonb       not null,
  method      text        not null,
  args        jsonb       not null,     -- personal arguments null
  sealed      jsonb,                    -- their ciphertexts
  at          timestamptz not null,
  by          text,
  meta        jsonb       not null,     -- the caller, the clock, the identifiers issued, the program
  primary key (tenant, position)
);
create index if not exists ev_calls_entity on ev_calls (tenant, entity_type, entity_id, position);
create index if not exists ev_calls_at on ev_calls (at);
create table if not exists rt_usage (     -- the parts of a program that ran (port.UsageStore, compiler plan 0051)
  program text    not null,               -- the program's hash
  day     date    not null,               -- a day, or the first of a month
  month   boolean not null default false,
  bits    bytea   not null,
  primary key (program, day, month)
);
create table if not exists rt_usage_units (  -- a program's units by name, in the order of its bits
  program text primary key,
  units   jsonb not null
);
create table if not exists ev_history (  -- the archived history of an import (port.HistoryArchive, RFC §32)
  tenant      text        not null,
  seq         int         not null,     -- the number in the order of time, from 1
  entity_type text        not null,
  entity_id   jsonb       not null,
  name        text        not null,
  args        jsonb       not null,     -- personal arguments null
  at          timestamptz not null,
  primary key (tenant, seq)
);
create index if not exists ev_history_entity on ev_history (tenant, entity_type, entity_id, seq);
-- who made an archived event in its source, when an import brought it,
-- whether it was made of a fact the source kept only as a state (compiler
-- plan 0068)
alter table ev_history add column if not exists by text;
alter table ev_history add column if not exists moved timestamptz;
alter table ev_history add column if not exists reconstructed bool not null default false;
create table if not exists rt_hub_payloads (
  id         bigserial primary key,
  payload    bytea       not null,
  created_at timestamptz not null default now()
);
create table if not exists rt_forget_log (  -- the forget log (decision 13 of RFC §20)
  tenant       text        not null,
  position     bigint      not null,
  subject_type text        not null,
  subject_id   text        not null,     -- the canonical JSON of the identifier
  at           timestamptz not null,
  primary key (tenant, position, subject_type, subject_id)
);
create index if not exists rt_forget_log_at on rt_forget_log (at);
create table if not exists rt_fences (  -- the tenants this main store holds or that left it (compiler plan 0047, A8)
  tenant   text primary key,
  moved_to text not null                -- the main store it went to; '' — held while it is moved
);
create table if not exists rt_features (     -- feature flag rollout (RFC §23.4)
  feature text not null,                     -- the full name: Ordering.tips
  tenant  text not null default '',          -- '' — all, or an actor in every tenant
  role    text not null default '',
  actor   text not null default '',          -- Ordering.Customer:<id>
  primary key (feature, tenant, role, actor)
);
create table if not exists rt_telemetry (     -- the logs' and traces' run-time switches (compiler plan 0048)
  key        text        not null,           -- logs.level, traces.sample
  tenant     text        not null default '', -- '' — every tenant
  context    text        not null default '',
  method     text        not null default '', -- Context.Type.Method
  value      text        not null,
  expires    timestamptz,                    -- null — never
  primary key (key, tenant, context, method)
);
create table if not exists rt_telemetry_log (  -- their journal
  id         bigserial   primary key,
  at         timestamptz not null,
  by         text        not null,
  key        text        not null,
  tenant     text        not null,
  context    text        not null,
  method     text        not null,
  value      text        not null,
  old        text        not null,
  reset      boolean     not null,
  expires    timestamptz
);
create table if not exists rt_feature_log (  -- the rollout change log
  id         bigserial   primary key,
  at         timestamptz not null,
  by         text        not null,
  feature    text        not null,
  on_        boolean     not null,
  tenant     text        not null,
  role       text        not null,
  actor      text        not null,
  everywhere boolean     not null
);
` + requestsDDL

// With RLS the policy lets through the tenant rows from reasonr.tenant; the
// value "*" is set only by the adapter itself in service transactions
// (schema, forget).

// ddlLock is the number of the advisory lock held while the schema changes:
// instances starting at the same time change the schema in turn.
const ddlLock = 0x7265_6173_6f6e_72 // "reasonr"

// runtimeMark is the system tables' DDL as it was last run, kept as the
// comment of rt_schema_versions: its "if not exists" statements take their
// tables' strongest locks even when nothing is missing (rt_outbox's, which
// every commit writes), so they run only when the DDL changed (compiler
// plan 0046) — not at each process's start, not in each migration.
var runtimeMark = func() string {
	sum := sha256.Sum256([]byte(runtimeDDL))
	return "reasonr runtime " + hex.EncodeToString(sum[:8])
}()

// execer is a pool or a transaction.
type execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ensureRuntime runs the system tables' DDL unless it ran already, and
// marks it; q is a transaction.
func ensureRuntime(ctx context.Context, q execer) error {
	var mark *string
	if err := q.QueryRow(ctx, "select obj_description(to_regclass('rt_schema_versions'), 'pg_class')").Scan(&mark); err != nil {
		return err
	}
	if mark != nil && *mark == runtimeMark {
		return nil
	}
	// Instances starting at once on a new database run it in turn (the
	// lock is held to the end of the transaction, re-entrant in one), and
	// the one that waited finds it ran.
	if _, err := q.Exec(ctx, "select pg_advisory_xact_lock($1)", int64(ddlLock)); err != nil {
		return err
	}
	if err := q.QueryRow(ctx, "select obj_description(to_regclass('rt_schema_versions'), 'pg_class')").Scan(&mark); err != nil {
		return err
	}
	if mark != nil && *mark == runtimeMark {
		return nil
	}
	if _, err := q.Exec(ctx, runtimeDDL); err != nil {
		return err
	}
	_, err := q.Exec(ctx, "comment on table rt_schema_versions is '"+runtimeMark+"'")
	return err
}

// LastSchema returns the last written model schema (port.Schemas).
func (s *Store) LastSchema(ctx context.Context, model string) ([]byte, error) {
	if err := retried(ctx, func() error {
		return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return ensureRuntime(ctx, tx) })
	}); err != nil {
		return nil, fmt.Errorf("postgres: system tables: %w", err)
	}
	var data []byte
	err := s.pool.QueryRow(ctx, "select schema from rt_schema_versions where model = $1 order by version desc limit 1", model).Scan(&data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	return data, err
}

// SchemaError: the schema cannot change without a manual intervention: for
// example, a new unique index has repeated values.
type SchemaError struct {
	Model string
	Msg   string
}

func (e *SchemaError) Error() string { return "postgres: model " + e.Model + ": " + e.Msg }

// EnsureSchema creates the system tables, the type tables, key columns and
// indexes of the layout l, has rewrite fill the new key columns of the
// tenants' rows and writes the schema version (port.Schemas). The change is
// idempotent and runs in one transaction under an advisory lock; then the
// rows of l.Rewrite are brought to the model (reseal.go).
func (s *Store) EnsureSchema(ctx context.Context, l *port.Layout, tenants []port.Tenant, rewrite port.Rewriter) error {
	var jobs []indexJob
	if err := retried(ctx, func() error {
		jobs = nil
		return s.changeSchema(context.WithValue(ctx, laterKey{}, &jobs), l, tenants, rewrite)
	}); err != nil {
		return err
	}
	// The new key columns of tables with rows are filled a page at a time
	// after the transaction, before the indexes on them are built.
	if _, err := s.fillKeys(ctx, l, tenants, rewrite, false); err != nil {
		return err
	}
	if err := s.buildIndexes(ctx, jobs); err != nil {
		return err
	}
	return s.resealModel(ctx, l, tenants, rewrite)
}

// changeSchema is EnsureSchema's transaction.
func (s *Store) changeSchema(ctx context.Context, l *port.Layout, tenants []port.Tenant, rewrite port.Rewriter) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	// A lock the change waits for longer than lock_timeout fails it, and
	// it is run again (retried): waiting longer, behind a long transaction,
	// would queue every write to the table behind it (compiler plan 0046).
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1), set_config('reasonr.tenant', '*', true), set_config('lock_timeout', '2s', true)", int64(ddlLock)); err != nil {
		return err
	}
	if err := ensureRuntime(ctx, tx); err != nil {
		return fmt.Errorf("postgres: system tables: %w", err)
	}
	tctx := s.withTx(ctx, tx)
	for i := range l.Tables {
		if err := s.ensureTable(tctx, tx, l, &l.Tables[i], tenants, rewrite); err != nil {
			return err
		}
	}
	sum := sha256.Sum256(l.Schema)
	hash := hex.EncodeToString(sum[:])
	var last string
	err = tx.QueryRow(ctx, "select source_hash from rt_schema_versions where model = $1 order by version desc limit 1", l.Model).Scan(&last)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && last != hash {
		if _, err := tx.Exec(ctx, "insert into rt_schema_versions (model, source_hash, schema) values ($1, $2, $3)", l.Model, hash, l.Schema); err != nil {
			return err
		}
	} else if err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// columnTypes returns the existing columns of a table and their types.
func columnTypes(ctx context.Context, tx querier, table string) (map[string]string, error) {
	rows, err := tx.Query(ctx, `select column_name, data_type from information_schema.columns
		where table_schema = current_schema() and table_name = $1`, table)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for rows.Next() {
		var n, t string
		if err := rows.Scan(&n, &t); err != nil {
			return nil, err
		}
		out[n] = t
	}
	return out, rows.Err()
}

func (s *Store) ensureTable(ctx context.Context, tx pgx.Tx, l *port.Layout, t *port.Table, tenants []port.Tenant, rewrite port.Rewriter) error {
	name := tableName(t)
	cols, err := columnTypes(ctx, tx, name)
	if err != nil {
		return err
	}
	if len(cols) == 0 {
		personal := ""
		if t.Personal {
			personal = "  sealed jsonb,\n  subjects text[],\n"
		}
		ddl := fmt.Sprintf("create table %s (\n  tenant text not null,\n  id %s not null,\n  version bigint not null,\n  state jsonb not null,\n%s  primary key (tenant, id)\n)",
			name, colTypes[t.ID], personal)
		if _, err := tx.Exec(ctx, ddl); err != nil {
			return fmt.Errorf("postgres: table %s: %w", name, err)
		}
		if s.rls {
			if _, err := tx.Exec(ctx, fmt.Sprintf(`alter table %[1]s enable row level security;
alter table %[1]s force row level security;
create policy tenant_isolation on %[1]s
  using (tenant = current_setting('reasonr.tenant', true) or current_setting('reasonr.tenant', true) = '*');`, name)); err != nil {
				return fmt.Errorf("postgres: RLS %s: %w", name, err)
			}
		}
	} else if have := cols["id"]; have != infoTypes[t.ID] {
		return &SchemaError{Model: l.Model, Msg: fmt.Sprintf("%s has an id column of type %s, the model requires %s: a manual migration is needed", name, have, infoTypes[t.ID])}
	}
	if _, sealed := cols["sealed"]; t.Personal && len(cols) > 0 && (!sealed || cols["subjects"] == "") {
		// Only when missing: the statement takes the table's strongest lock
		// even when its columns exist.
		if _, err := tx.Exec(ctx, fmt.Sprintf("alter table %[1]s add column if not exists sealed jsonb, add column if not exists subjects text[]", name)); err != nil {
			return fmt.Errorf("postgres: personal data columns of %s: %w", name, err)
		}
	}
	if t.Personal {
		// Rows with a subject's data for forget (RFC §20).
		var exists bool
		if err := tx.QueryRow(ctx, "select to_regclass($1) is not null", subjectsIndex(t)).Scan(&exists); err != nil {
			return err
		}
		if !exists {
			if err := createIndex(ctx, tx, len(cols) > 0, false, subjectsIndex(t), fmt.Sprintf("index %%s on %s using gin (subjects)", name)); err != nil {
				return fmt.Errorf("postgres: the subject index of %s: %w", name, err)
			}
		}
	}
	added := false
	for _, k := range t.Keys {
		have, ok := cols[k.Name]
		if ok && slices.Contains(l.Replace, t.Type+"."+k.Name) {
			// A field became or stopped being personal (RFC §20): the blind
			// column is replaced with a plain one or the other way round,
			// together with the indexes.
			if _, err := tx.Exec(ctx, fmt.Sprintf("alter table %s drop column %s", name, k.Name)); err != nil {
				return fmt.Errorf("postgres: column %s.%s: %w", name, k.Name, err)
			}
			ok = false
		}
		switch {
		case !ok:
			if _, err := tx.Exec(ctx, fmt.Sprintf("alter table %s add column %s %s", name, k.Name, colTypes[k.Kind])); err != nil {
				return fmt.Errorf("postgres: column %s.%s: %w", name, k.Name, err)
			}
			added = true
		case have == "integer" && k.Kind == port.ColInt: // key columns of previous versions
		case have != infoTypes[k.Kind]:
			return &SchemaError{Model: l.Model, Msg: fmt.Sprintf("column %s.%s has type %s, the model requires %s: a manual migration is needed",
				name, k.Name, have, infoTypes[k.Kind])}
		}
	}
	_, deferred := ctx.Value(laterKey{}).(*[]indexJob)
	if added && len(cols) > 0 && len(tenants) > 0 && !deferred {
		// The new key columns are filled before the indexes on them; in
		// EnsureSchema a page at a time after the transaction (fillKeys).
		_, hasSealed := cols["sealed"]
		if _, _, err := backfill(ctx, tx, t, hasSealed, tenants, rewrite, nil); err != nil {
			return err
		}
	}
	if added && len(cols) > 0 {
		// The previous release, running until the rollout ends, writes rows
		// without the new columns: reasonrd migrate --finish fills them again
		// (compiler plan 0046).
		if _, err := tx.Exec(ctx, "insert into rt_pending_keys (model, tbl) values ($1, $2) on conflict do nothing", l.Model, name); err != nil {
			return err
		}
	}
	for i := range t.Indexes {
		plan, _ := s.plans.For(t, &t.Indexes[i])
		if err := ensureIndex(ctx, tx, l.Model, t, &t.Indexes[i], plan, len(cols) > 0); err != nil {
			return err
		}
	}
	return nil
}

// readTable is t as stored: with the sealed column when it exists (a field
// that stopped being personal still has its ciphertexts).
func readTable(t *port.Table, hasSealed bool) *port.Table {
	if !hasSealed || t.Personal {
		return t
	}
	rt := *t
	rt.Personal = true
	return &rt
}

// backfill fills the new key columns of the tenants' rows: rewrite reads
// the values from the state by the current schema (fields with previous
// names by was), blind ones from the decrypted values.
func backfill(ctx context.Context, tx pgx.Tx, t *port.Table, hasSealed bool, tenants []port.Tenant, rewrite port.Rewriter, page *backfillPage) (int, bool, error) {
	names := make([]string, len(tenants))
	for i, tn := range tenants {
		names[i] = string(tn)
	}
	rt := readTable(t, hasSealed)
	query := "select tenant, " + columns(rt) + keyColumns(t) + " from " + tableName(t) + " where tenant = any($1::text[])"
	args := []any{names}
	if page != nil {
		if page.started {
			query += " and (tenant, id) > ($2, $3)"
			args = append(args, page.tenant, page.id)
		}
		query += fmt.Sprintf(" order by tenant, id limit %d", page.size)
	}
	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return 0, false, err
	}
	type found struct {
		tenant string
		row    port.Row
	}
	var all []found
	for rows.Next() {
		var f found
		var version int64
		var subjects []string
		dest := []any{&f.tenant, &f.row.ID, &version, &f.row.State}
		if rt.Personal {
			dest = append(dest, &f.row.Sealed, &subjects)
		}
		f.row.Keys = make([]port.Scalar, len(t.Keys))
		for i := range f.row.Keys {
			dest = append(dest, &f.row.Keys[i])
		}
		if err := rows.Scan(dest...); err != nil {
			rows.Close()
			return 0, false, err
		}
		f.row.Version, f.row.Subjects = uint64(version), subjectRefs(subjects)
		for i, k := range t.Keys {
			f.row.Keys[i] = keyScalar(k.Kind, f.row.Keys[i])
		}
		all = append(all, f)
	}
	if err := rows.Err(); err != nil {
		return 0, false, err
	}
	if page != nil && len(all) > 0 {
		page.started, page.tenant, page.id = true, all[len(all)-1].tenant, all[len(all)-1].row.ID
	}
	for _, f := range all {
		out, changed, err := rewrite(ctx, port.Tenant(f.tenant), rt, f.row)
		if err != nil {
			return 0, false, err
		}
		if !changed {
			continue
		}
		set := []string{}
		args := []any{f.tenant, f.row.ID}
		for i, k := range t.Keys {
			args = append(args, out.Keys[i])
			set = append(set, fmt.Sprintf("%s = $%d", k.Name, len(args)))
		}
		if _, err := tx.Exec(ctx, "update "+tableName(t)+" set "+strings.Join(set, ", ")+" where tenant = $1 and id = $2", args...); err != nil {
			return 0, false, fmt.Errorf("postgres: filling the keys of %s: %w", tableName(t), err)
		}
	}
	return len(all), page != nil && len(all) == page.size, nil
}

// backfillPage is a page of backfill by (tenant, id): the last row read.
type backfillPage struct {
	size    int
	started bool
	tenant  string
	id      any
}

// FinishKeys fills again the key columns a migration added on tables with
// rows (port.KeyFinisher, reasonrd migrate --finish): the previous
// release, running until the rollout ended, wrote rows without them. It
// goes a page at a time, each in its own short transaction, then clears
// the table's mark; it returns the rows rewritten.
func (s *Store) FinishKeys(ctx context.Context, l *port.Layout, tenants []port.Tenant, rewrite port.Rewriter) (int64, error) {
	return s.fillKeys(ctx, l, tenants, rewrite, true)
}

// fillKeys fills the marked key columns of the model's tables a page at a
// time, each page in its own short transaction; clear removes the marks
// (after the rollout), otherwise they stay for reasonrd migrate --finish.
func (s *Store) fillKeys(ctx context.Context, l *port.Layout, tenants []port.Tenant, rewrite port.Rewriter, clear bool) (int64, error) {
	if err := s.runtimeTables(ctx); err != nil {
		return 0, err
	}
	rows, err := s.pool.Query(ctx, "select tbl from rt_pending_keys where model = $1", l.Model)
	if err != nil {
		return 0, err
	}
	pending, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	var total int64
	for _, name := range pending {
		var t *port.Table
		for i := range l.Tables {
			if tableName(&l.Tables[i]) == name {
				t = &l.Tables[i]
			}
		}
		if t != nil && len(tenants) > 0 {
			var hasSealed bool
			if err := s.pool.QueryRow(ctx, `select exists (select 1 from information_schema.columns
				where table_schema = current_schema() and table_name = $1 and column_name = 'sealed')`, name).Scan(&hasSealed); err != nil {
				return total, err
			}
			page := &backfillPage{size: 1000}
			for more := true; more; {
				err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
					if _, err := tx.Exec(ctx, "select set_config('reasonr.tenant', '*', true)"); err != nil {
						return err
					}
					n, next, err := backfill(s.withTx(ctx, tx), tx, t, hasSealed, tenants, rewrite, page)
					total += int64(n)
					more = next
					return err
				})
				if err != nil {
					return total, fmt.Errorf("postgres: finishing the keys of %s: %w", name, err)
				}
			}
		}
		if !clear {
			continue
		}
		if _, err := s.pool.Exec(ctx, "delete from rt_pending_keys where model = $1 and tbl = $2", l.Model, name); err != nil {
			return total, err
		}
	}
	return total, nil
}

func ensureIndex(ctx context.Context, tx pgx.Tx, model string, t *port.Table, ix *port.Index, plan port.Plan, existing bool) error {
	iname := indexName(t, ix)
	if ix.Text {
		if plan.Using != "" && plan.Using != "gin" {
			return &SchemaError{Model: model, Msg: fmt.Sprintf("index %s.%s: a text index is built using gin, not %s", t.Type, ix.Source, plan.Using)}
		}
		return ensureTextIndex(ctx, tx, t, ix, iname, existing)
	}
	using := plan.Using
	if using == "" {
		using = "btree"
	}
	want := append([]string{"tenant"}, ix.Columns...)
	if !ix.Unique && using == "btree" {
		want = append(want, "id")
	}
	switch {
	case using != "btree" && using != "hash" && using != "brin":
		return &SchemaError{Model: model, Msg: fmt.Sprintf("index %s.%s: plan using %s is not supported (btree, hash, brin)", t.Type, ix.Source, using)}
	case using != "btree" && ix.Unique:
		return &SchemaError{Model: model, Msg: fmt.Sprintf("index %s.%s: a unique index is built using btree, not %s", t.Type, ix.Source, using)}
	case using == "hash" && len(ix.Columns) != 1:
		return &SchemaError{Model: model, Msg: fmt.Sprintf("index %s.%s: a hash index has one key", t.Type, ix.Source)}
	case using == "hash":
		want = ix.Columns // a hash index has one column; the tenant condition filters its matches
	}
	// The columns of an existing index: for a field renamed with was, the key
	// is in a new column, and the index with the same name is recreated.
	var have []string
	var method *string
	err := tx.QueryRow(ctx, `select array_agg(a.attname::text order by k.ord), min(am.amname::text) from pg_class c
		join pg_namespace n on n.oid = c.relnamespace and n.nspname = current_schema()
		join pg_am am on am.oid = c.relam
		join pg_index i on i.indexrelid = c.oid
		cross join unnest(i.indkey) with ordinality k(attnum, ord)
		join pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.attnum
		where c.relname = $1`, iname).Scan(&have, &method)
	if err != nil {
		return err
	}
	if slices.Equal(have, want) && method != nil && *method == using {
		return nil
	}
	replace := have != nil
	if using != "btree" {
		return createIndex(ctx, tx, existing, replace, iname, fmt.Sprintf("index %%s on %s using %s (%s)", tableName(t), using, strings.Join(want, ", ")))
	}
	cols := []string{"tenant"}
	for i, c := range ix.Columns {
		if ix.Desc[i] {
			cols = append(cols, c+" desc nulls last")
		} else {
			cols = append(cols, c+" asc nulls first")
		}
	}
	if !ix.Unique {
		cols = append(cols, "id")
		return createIndex(ctx, tx, existing, replace, iname, fmt.Sprintf("index %%s on %s (%s)", tableName(t), strings.Join(cols, ", ")))
	}
	// Before a unique index — a duplicate check: the error lists the repeated
	// values so that a manual migration fixes them.
	var notNull []string
	for _, c := range ix.Columns {
		notNull = append(notNull, c+" is not null")
	}
	group := "tenant, " + strings.Join(ix.Columns, ", ")
	dupSQL := fmt.Sprintf("select %s, count(*) from %s where %s group by %s having count(*) > 1 limit 10",
		"tenant::text || ': ' || concat_ws(', ', "+strings.Join(ix.Columns, "::text, ")+"::text)", tableName(t), strings.Join(notNull, " and "), group)
	dupErr := fmt.Sprintf("the unique index %s.%s cannot be created: repeated values %%s", t.Type, ix.Name)
	if err := checkDups(ctx, tx, model, dupSQL, dupErr); err != nil {
		return err
	}
	if later, ok := ctx.Value(laterKey{}).(*[]indexJob); ok && existing {
		// A key column filled after the transaction is checked again
		// before the build.
		*later = append(*later, indexJob{name: iname, what: fmt.Sprintf("unique index %%s on %s (%s)", tableName(t), strings.Join(cols, ", ")),
			replace: replace, model: model, dups: dupSQL, dupErr: dupErr})
		return nil
	}
	return createIndex(ctx, tx, existing, replace, iname, fmt.Sprintf("unique index %%s on %s (%s)", tableName(t), strings.Join(cols, ", ")))
}

// checkDups runs the duplicate check of a unique index: a SchemaError lists
// the repeated values (dupErr has a %s for them) so that a manual
// migration fixes them. Without the prepared statement cache: a key column
// may have changed its type (blind ↔ plain), while the same query text is
// already prepared.
func checkDups(ctx context.Context, q interface {
	Query(context.Context, string, ...any) (pgx.Rows, error)
}, model, dupSQL, dupErr string) error {
	rows, err := q.Query(ctx, dupSQL, pgx.QueryExecModeSimpleProtocol)
	if err != nil {
		return err
	}
	var dups []string
	for rows.Next() {
		var key string
		var n int64
		if err := rows.Scan(&key, &n); err != nil {
			return err
		}
		dups = append(dups, fmt.Sprintf("%s (%d rows)", key, n))
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(dups) > 0 {
		return &SchemaError{Model: model, Msg: fmt.Sprintf(dupErr, strings.Join(dups, "; "))}
	}
	return nil
}

// ensureTextIndex creates the GIN index of an @text index over its words
// column (compiler plan 0026), replacing an index of the same name that is
// not one.
func ensureTextIndex(ctx context.Context, tx pgx.Tx, t *port.Table, ix *port.Index, iname string, existing bool) error {
	var def string
	err := tx.QueryRow(ctx, `select pg_get_indexdef(c.oid) from pg_class c
		join pg_namespace n on n.oid = c.relnamespace and n.nspname = current_schema()
		where c.relname = $1 and c.relkind = 'i'`, iname).Scan(&def)
	switch {
	case errors.Is(err, pgx.ErrNoRows):
	case err != nil:
		return err
	case strings.Contains(def, "USING gin") && strings.Contains(def, ix.Columns[0]):
		return nil
	}
	return createIndex(ctx, tx, existing, def != "", iname, fmt.Sprintf("index %%s on %s using gin (%s)", tableName(t), textVector(ix.Columns[0])))
}

// laterKey carries the index builds EnsureSchema runs after its
// transaction (*[]indexJob).
type laterKey struct{}

// indexJob is an index on a table that has rows, built without blocking
// its writes after the migration's transaction (compiler plan 0046):
// what is "unique index %s on t (…)" with the index's name.
type indexJob struct {
	name, what string
	replace    bool // an index of the name exists in another form
	// model, dups and dupErr: a unique index's duplicate check, run again
	// before the build (its key column may have been filled after the
	// transaction).
	model, dups, dupErr string
}

// createIndex creates the index name ("[unique] index %s on …" in what):
// on a new table, or outside EnsureSchema (PlanSchema times it), in the
// transaction; on a table with rows, after it, concurrently.
func createIndex(ctx context.Context, tx pgx.Tx, existing, replace bool, name, what string) error {
	if later, ok := ctx.Value(laterKey{}).(*[]indexJob); ok && existing {
		*later = append(*later, indexJob{name: name, what: what, replace: replace})
		return nil
	}
	if replace {
		if _, err := tx.Exec(ctx, "drop index "+name); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, "create "+fmt.Sprintf(what, name))
	return err
}

// buildIndexes builds the indexes on tables with rows concurrently, which
// takes no lock writes wait on: one process at a time (an advisory lock
// of its own), a build an earlier attempt left invalid dropped first; an
// index replaced in another form is built under a new name and swapped in
// by a rename.
func (s *Store) buildIndexes(ctx context.Context, jobs []indexJob) error {
	if len(jobs) == 0 {
		return nil
	}
	conn, err := s.pool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	if _, err := conn.Exec(ctx, "select pg_advisory_lock($1)", int64(ddlLock+1)); err != nil {
		return err
	}
	defer func() {
		_, _ = conn.Exec(context.WithoutCancel(ctx), "select pg_advisory_unlock($1)", int64(ddlLock+1))
	}()
	for _, j := range jobs {
		target := j.name
		if j.replace {
			target = j.name + "_next"
		}
		var valid *bool
		err := conn.QueryRow(ctx, `select i.indisvalid from pg_class c
			join pg_namespace n on n.oid = c.relnamespace and n.nspname = current_schema()
			join pg_index i on i.indexrelid = c.oid where c.relname = $1`, target).Scan(&valid)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if valid != nil && !*valid {
			if _, err := conn.Exec(ctx, "drop index concurrently "+target); err != nil {
				return fmt.Errorf("postgres: index %s: %w", target, err)
			}
		}
		if j.dups != "" {
			if err := checkDups(ctx, conn, j.model, j.dups, j.dupErr); err != nil {
				return err
			}
		}
		create := "create " + fmt.Sprintf(strings.Replace(j.what, "index %s", "index concurrently if not exists %s", 1), target)
		if _, err := conn.Exec(ctx, create); err != nil {
			return fmt.Errorf("postgres: index %s: %w", j.name, err)
		}
		if j.replace {
			if err := pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
				if _, err := tx.Exec(ctx, "drop index if exists "+j.name); err != nil {
					return err
				}
				_, err := tx.Exec(ctx, "alter index "+target+" rename to "+j.name)
				return err
			}); err != nil {
				return fmt.Errorf("postgres: index %s: %w", j.name, err)
			}
		}
	}
	return nil
}

// PlanSchema is what EnsureSchema would do (port.SchemaPlanner, reasonrd
// migrate --plan): the same change in a transaction that is rolled back,
// each statement recorded with its time, then the rows the change rewrites
// after it counted. Run it against a copy of production (a drill's
// restore): its statements take their locks while they run.
func (s *Store) PlanSchema(ctx context.Context, l *port.Layout, tenants []port.Tenant, rewrite port.Rewriter) (*port.SchemaPlan, error) {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "select pg_advisory_xact_lock($1), set_config('reasonr.tenant', '*', true)", int64(ddlLock)); err != nil {
		return nil, err
	}
	plan := &port.SchemaPlan{Rewrite: map[string]int64{}}
	// The tables before the change: a lock on one made by the change
	// blocks no writer.
	rows, err := tx.Query(ctx, "select c.relname from pg_class c join pg_namespace n on n.oid = c.relnamespace where n.nspname = current_schema() and c.relkind in ('r', 'p')")
	if err != nil {
		return nil, err
	}
	before, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	rtx := recordingTx{Tx: tx, plan: plan, existed: map[string]bool{}, held: map[string]bool{}}
	for _, t := range before {
		rtx.existed[t] = true
	}
	// The system tables' DDL, when it changed, with its locks.
	if err := ensureRuntime(ctx, rtx); err != nil {
		return nil, fmt.Errorf("postgres: system tables: %w", err)
	}
	// As EnsureSchema runs it: an index on a table with rows built after
	// the transaction, new key columns filled after it.
	var jobs []indexJob
	tctx := context.WithValue(s.withTx(ctx, rtx), laterKey{}, &jobs)
	for i := range l.Tables {
		if err := s.ensureTable(tctx, rtx, l, &l.Tables[i], tenants, rewrite); err != nil {
			return nil, err
		}
	}
	for _, j := range jobs {
		plan.Later = append(plan.Later, port.SchemaStep{Statement: "create " + strings.Replace(fmt.Sprintf(j.what, j.name), "index ", "index concurrently ", 1), Times: 1})
	}
	pending, err := tx.Query(ctx, "select tbl from rt_pending_keys where model = $1 order by tbl", l.Model)
	if err != nil {
		return nil, err
	}
	fills, err := pgx.CollectRows(pending, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	for _, t := range fills {
		plan.Later = append(plan.Later, port.SchemaStep{Statement: "the new key columns of " + t + " filled a page at a time", Times: 1})
	}
	for _, name := range l.Rewrite {
		for i := range l.Tables {
			if t := &l.Tables[i]; t.Type == name {
				var n int64
				if err := tx.QueryRow(ctx, "select count(*) from "+tableName(t)).Scan(&n); err != nil {
					return nil, err
				}
				plan.Rewrite[tableName(t)] = n
			}
		}
	}
	return plan, nil
}

// recordingTx records the statements a schema change executes, a repeated
// one (a row's rewrite) as one step.
type recordingTx struct {
	pgx.Tx
	plan *port.SchemaPlan
	// existed are the tables before the change; held, those a step
	// already locked.
	existed, held map[string]bool
}

func (r recordingTx) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	start := time.Now()
	tag, err := r.Tx.Exec(ctx, sql, args...)
	took := time.Since(start)
	sql = strings.Join(strings.Fields(sql), " ")
	if n := len(r.plan.Steps); n > 0 && r.plan.Steps[n-1].Statement == sql {
		r.plan.Steps[n-1].Times++
		r.plan.Steps[n-1].Took += took
	} else {
		r.plan.Steps = append(r.plan.Steps, port.SchemaStep{Statement: sql, Times: 1, Took: took})
	}
	if err == nil {
		err = r.locks(ctx)
	}
	return tag, err
}

// locks adds to the last step the tables it locked against writes (compiler
// plan 0046): PostgreSQL's own record of the transaction's locks, which
// hold until the change commits.
func (r recordingTx) locks(ctx context.Context) error {
	rows, err := r.Tx.Query(ctx, `select c.relname, l.mode, greatest(c.reltuples, 0)::bigint from pg_locks l
		join pg_class c on c.oid = l.relation
		where l.pid = pg_backend_pid() and l.granted and c.relkind in ('r', 'p')
		and l.mode in ('ShareLock', 'ShareRowExclusiveLock', 'ExclusiveLock', 'AccessExclusiveLock')
		order by c.relname`)
	if err != nil {
		return err
	}
	defer rows.Close()
	step := &r.plan.Steps[len(r.plan.Steps)-1]
	for rows.Next() {
		var lk port.TableLock
		if err := rows.Scan(&lk.Table, &lk.Mode, &lk.Rows); err != nil {
			return err
		}
		if !r.existed[lk.Table] || r.held[lk.Table] {
			continue
		}
		r.held[lk.Table] = true
		lk.Reads = lk.Mode == "AccessExclusiveLock"
		step.Blocks = append(step.Blocks, lk)
	}
	return rows.Err()
}
