package postgres

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// The call journal (port.CallLog, compiler plan 0051): ev_calls keeps each
// unit of work's call beside its events — its arguments with the personal
// ones null and sealed beside them, the rest in meta — until the journal's
// retention.

var _ port.CallLog = (*Store)(nil)

// AppendCalls writes calls; a call written again is kept as it was.
func (s *Store) AppendCalls(ctx context.Context, calls []port.CallRecord) error {
	b := &pgx.Batch{}
	for _, c := range calls {
		b.Queue(`insert into ev_calls (tenant, position, kind, entity_type, entity_id, method, args, sealed, at, by, meta)
			values ($1, $2, $3, $4, $5, $6, $7, $8, $9, nullif($10, ''), $11) on conflict do nothing`,
			string(c.Tenant), int64(c.Position), c.Kind, c.Type, c.ID, c.Method, c.Args, nullJSON(c.Sealed), c.At, c.By, c.Meta)
	}
	if b.Len() == 0 {
		return nil
	}
	return s.pool.SendBatch(ctx, b).Close()
}

// ReadCalls reads a unit's call, or an entity's calls newest first.
func (s *Store) ReadCalls(ctx context.Context, tenant port.Tenant, q port.CallQuery) ([]port.CallRecord, error) {
	limit := q.Limit
	if limit <= 0 {
		limit = 100
	}
	sql := `select position, kind, entity_type, entity_id::text, method, args::text, coalesce(sealed::text, ''), at, coalesce(by, ''), meta::text
		from ev_calls where tenant = $1`
	args := []any{string(tenant)}
	switch {
	case q.Position != 0:
		sql += " and position = $2"
		args = append(args, int64(q.Position))
	case q.Type != "" && len(q.ID) > 0:
		sql += " and entity_type = $2 and entity_id = $3::jsonb"
		args = append(args, q.Type, string(q.ID))
	case q.Type != "":
		sql += " and entity_type = $2"
		args = append(args, q.Type)
	}
	sql += " order by position desc limit " + strconv.Itoa(limit)
	rows, err := s.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []port.CallRecord
	for rows.Next() {
		var (
			pos                                        int64
			kind, typ, id, method, a, sealed, by, meta string
			at                                         time.Time
		)
		if err := rows.Scan(&pos, &kind, &typ, &id, &method, &a, &sealed, &at, &by, &meta); err != nil {
			return nil, err
		}
		r := port.CallRecord{Tenant: tenant, Position: port.Position(pos), Kind: kind, Type: typ, ID: []byte(id), Method: method,
			Args: []byte(a), At: at, By: by, Meta: []byte(meta)}
		if sealed != "" {
			r.Sealed = []byte(sealed)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// DropCalls deletes the calls of the units before the moment.
func (s *Store) DropCalls(ctx context.Context, before time.Time) (int64, error) {
	tag, err := s.pool.Exec(ctx, "delete from ev_calls where at < $1", before)
	return tag.RowsAffected(), err
}
