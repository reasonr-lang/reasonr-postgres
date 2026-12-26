package postgres

import (
	"context"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// Append appends the events of units of work to ev_events
// (port.EventLog); a repeated unit — by the key (position, entity, event)
// — is skipped. Personal arguments are encrypted with the subject keys from
// Event.Subjects of the versions they were decrypted with from the outbox
// (CommittedUnit.Keys), and the engine does not decrypt them when reading
// the log (RFC §20).
func (s *Store) Append(ctx context.Context, events []port.EventRecord) error {
	b := &pgx.Batch{}
	for _, e := range events {
		b.Queue(`insert into ev_events (tenant, position, entity, seq, entity_type, entity_id, version, name, args, sealed, at, by)
			values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, nullif($12, '')) on conflict do nothing`,
			string(e.Tenant), int64(e.Position), e.Entity, e.Seq, e.Type, e.ID, int64(e.Version), e.Name, e.Args, nullJSON(e.Sealed), e.At, e.By)
	}
	if b.Len() == 0 {
		return nil
	}
	return s.pool.SendBatch(ctx, b).Close()
}

var _ port.EventFeed = (*Store)(nil)

// ReadEvents reads ev_events in primary key order (port.EventFeed): the
// arguments as written, personal ones null. The field order in the argument
// JSON is the jsonb order, not the schema's.
func (s *Store) ReadEvents(ctx context.Context, after, upto port.Position, limit int) ([]port.EventRecord, error) {
	q := `select tenant, position, seq, entity_type, entity_id::text, name, args::text, at, coalesce(by, ''), coalesce(sealed::text, '') from ev_events
		where position > $1 and position <= $2 order by position, entity, seq`
	if limit > 0 {
		q += " limit " + strconv.Itoa(limit)
	}
	rows, err := s.pool.Query(ctx, q, int64(after), int64(upto))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []port.EventRecord
	for rows.Next() {
		var (
			tenant, typ, id, name, args, by, sealed string
			pos                                     int64
			seq                                     int
			at                                      time.Time
		)
		if err := rows.Scan(&tenant, &pos, &seq, &typ, &id, &name, &args, &at, &by, &sealed); err != nil {
			return nil, err
		}
		r := port.EventRecord{Tenant: port.Tenant(tenant), Position: port.Position(pos), Seq: seq,
			Type: typ, Name: name, ID: []byte(id), At: at.UTC(), Args: []byte(args), By: by}
		if sealed != "" {
			r.Sealed = []byte(sealed) // the ciphertexts the bus carries to the framework's processes
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

var _ port.EventHistory = (*Store)(nil)

// History reads the events of one entity newest first (port.EventHistory)
// by the indexes ev_events_entity and ev_history_entity: the entity's own
// events, then its archived history (position 0).
func (s *Store) History(ctx context.Context, tenant port.Tenant, typ string, id []byte, before port.HistoryCursor, limit int) ([]port.EventRecord, error) {
	own := `select position, seq, name, args, at, coalesce(by, '') as by, coalesce(sealed::text, '') as sealed,
		null::timestamptz as moved, false as reconstructed from ev_events
		where tenant = $1 and entity_type = $2 and entity_id = $3::jsonb`
	archived := `select 0::bigint, seq, name, args, at, coalesce(by, ''), '', moved, reconstructed from ev_history
		where tenant = $1 and entity_type = $2 and entity_id = $3::jsonb`
	args := []any{string(tenant), typ, string(id)}
	if before != (port.HistoryCursor{}) {
		own += ` and (position, seq) < ($4, $5)`
		archived += ` and (0::bigint, seq) < ($4, $5)`
		args = append(args, int64(before.Position), before.Seq)
	}
	q := `select position, seq, name, args::text, at, by, sealed, moved, reconstructed from (` + own + ` union all ` + archived + `) e
		order by position desc, seq desc limit ` + strconv.Itoa(limit)
	rows, err := s.pool.Query(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []port.EventRecord
	for rows.Next() {
		var (
			pos                   int64
			seq                   int
			name, arg, by, sealed string
			at                    time.Time
			moved                 *time.Time
			reconstructed         bool
		)
		if err := rows.Scan(&pos, &seq, &name, &arg, &at, &by, &sealed, &moved, &reconstructed); err != nil {
			return nil, err
		}
		r := port.EventRecord{Tenant: tenant, Position: port.Position(pos), Seq: seq,
			Type: typ, ID: id, Name: name, Args: []byte(arg), At: at.UTC(), By: by, Reconstructed: reconstructed}
		if moved != nil {
			r.Moved = moved.UTC()
		}
		if sealed != "" {
			r.Sealed = []byte(sealed) // the ciphertexts of its personal arguments (compiler plan 0051)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

var _ port.HistoryArchive = (*Store)(nil)

// ArchiveEvents adds events to a tenant's archived history
// (port.HistoryArchive); a repeated number is skipped.
func (s *Store) ArchiveEvents(ctx context.Context, events []port.EventRecord) error {
	b := &pgx.Batch{}
	for _, e := range events {
		var moved *time.Time
		if !e.Moved.IsZero() {
			moved = &e.Moved
		}
		b.Queue(`insert into ev_history (tenant, seq, entity_type, entity_id, name, args, at, by, moved, reconstructed)
			values ($1, $2, $3, $4, $5, $6, $7, nullif($8, ''), $9, $10) on conflict do nothing`,
			string(e.Tenant), e.Seq, e.Type, e.ID, e.Name, e.Args, e.At, e.By, moved, e.Reconstructed)
		if b.Len() == 1000 {
			if err := s.pool.SendBatch(ctx, b).Close(); err != nil {
				return err
			}
			b = &pgx.Batch{}
		}
	}
	if b.Len() == 0 {
		return nil
	}
	return s.pool.SendBatch(ctx, b).Close()
}

// ArchivedEvents passes a tenant's archived history in the order of the
// numbers (port.HistoryArchive).
func (s *Store) ArchivedEvents(ctx context.Context, tenant port.Tenant, fn func(port.EventRecord) error) error {
	rows, err := s.pool.Query(ctx, `select seq, entity_type, entity_id::text, name, args::text, at, coalesce(by, ''), moved, reconstructed
		from ev_history where tenant = $1 order by seq`, string(tenant))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			seq                     int
			typ, id, name, args, by string
			at                      time.Time
			moved                   *time.Time
			reconstructed           bool
		)
		if err := rows.Scan(&seq, &typ, &id, &name, &args, &at, &by, &moved, &reconstructed); err != nil {
			return err
		}
		r := port.EventRecord{Tenant: tenant, Seq: seq, Type: typ, ID: []byte(id), Name: name, Args: []byte(args), At: at.UTC(),
			By: by, Reconstructed: reconstructed}
		if moved != nil {
			r.Moved = moved.UTC()
		}
		if err := fn(r); err != nil {
			return err
		}
	}
	return rows.Err()
}
