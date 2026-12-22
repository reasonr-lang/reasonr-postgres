package postgres

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/reasonr-lang/reasonr-engine/port"
)

// The analytics rows (compiler plan 0047, D15): a schema per tenant —
// an_<tenant> — so no table holds two tenants' rows and a tenant's BI user
// can be given its schema alone; a table per entity type, a row per event:
// _pos and _seq (its key: a repeated batch adds nothing), _event, _id,
// _at, _by (who made the unit of work: committedBy), then a column per
// field of its events. _applied keeps the position
// the rows were written up to. A BRIN index on _at keeps a range of time
// cheap to read; the rows only ever grow.

var _ port.AnalyticsStore = (*Store)(nil)

// analyticsSchema is a tenant's schema: an_ and the tenant's name, its
// letters and digits kept and the rest as _xx.
func analyticsSchema(t port.Tenant) string {
	var b strings.Builder
	b.WriteString("an_")
	for _, r := range string(t) {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
		case r >= 'A' && r <= 'Z':
			b.WriteRune(r + 'a' - 'A')
		default:
			fmt.Fprintf(&b, "_%x", r)
		}
	}
	return b.String()
}

func anTable(t port.Tenant, typ string) string {
	return pgx.Identifier{analyticsSchema(t), typ}.Sanitize()
}

// scopeTable keeps a type's entities' current scope fields.
func scopeTable(t port.Tenant, typ string) string {
	return pgx.Identifier{analyticsSchema(t), typ + "@scope"}.Sanitize()
}

// queueScopes upserts the entities' scope fields: a row replaces an older one.
func queueScopes(batch *pgx.Batch, sr port.ScopeRows) {
	cols := []string{"id", "_version"}
	set := []string{"_version = excluded._version"}
	for _, c := range sr.Table.Scope {
		n := pgx.Identifier{"@" + c.Name}.Sanitize()
		cols = append(cols, n)
		set = append(set, n+" = excluded."+n)
	}
	ph := make([]string, len(cols))
	for i := range ph {
		ph[i] = "$" + strconv.Itoa(i+1)
	}
	st := scopeTable(sr.Tenant, sr.Table.Type)
	q := "insert into " + st + " (" + strings.Join(cols, ", ") + ") values (" + strings.Join(ph, ", ") + ") on conflict (id) do update set " +
		strings.Join(set, ", ") + " where " + st + "._version <= excluded._version"
	for _, r := range sr.Rows {
		args := []any{sqlValue(sr.Table.ID, false, r.ID), int64(r.Version)}
		for i, c := range sr.Table.Scope {
			var v port.Scalar
			if i < len(r.Values) {
				v = r.Values[i]
			}
			args = append(args, sqlValue(c.Kind, c.List, v))
		}
		batch.Queue(q, args...)
	}
}

// columnType is a column's SQL type.
func columnType(c port.AnalyticsColumn) string {
	t := kindType(c.Kind)
	if c.List {
		return t + "[]"
	}
	return t
}

func kindType(k port.AnalyticsKind) string {
	switch k {
	case port.AInt, port.ADuration, port.ATime:
		return "bigint"
	case port.AFloat:
		return "double precision"
	case port.ADecimal:
		return "numeric(38,18)"
	case port.ABool:
		return "boolean"
	case port.AUUID:
		return "uuid"
	case port.ADate:
		return "date"
	case port.ATimestamp:
		return "timestamptz"
	}
	return "text"
}

// EnsureAnalytics creates the tenants' schemas, tables and missing columns.
// A new column is nullable without a default: adding it rewrites nothing
// and takes the table's lock for a moment (compiler plan 0046).
func (s *Store) EnsureAnalytics(ctx context.Context, l *port.AnalyticsLayout, tenants []port.Tenant) error {
	for _, tenant := range tenants {
		sch := pgx.Identifier{analyticsSchema(tenant)}.Sanitize()
		stmts := []string{
			"create schema if not exists " + sch,
			"create table if not exists " + sch + "._applied (one boolean primary key default true check (one), pos bigint not null)",
		}
		for _, t := range l.Tables {
			name := anTable(tenant, t.Type)
			stmts = append(stmts, "create table if not exists "+name+` (_pos bigint not null, _seq integer not null, _event text not null, _id `+
				kindType(t.ID)+` not null, _at timestamptz not null, _by text, primary key (_pos, _seq))`,
				// A table made before committedBy (0.8.1) gets the column.
				"alter table "+name+" add column if not exists _by text")
			// The columns in one statement: a new tenant's tables take one
			// round trip each, not one per field.
			if len(t.Columns) > 0 {
				adds := make([]string, len(t.Columns))
				for i, c := range t.Columns {
					adds[i] = "add column if not exists " + pgx.Identifier{c.Name}.Sanitize() + " " + columnType(c)
				}
				stmts = append(stmts, "alter table "+name+" "+strings.Join(adds, ", "))
			}
			stmts = append(stmts,
				"create index if not exists "+pgx.Identifier{anIndexName(t.Type, "at")}.Sanitize()+" on "+name+" using brin (_at)",
				"create index if not exists "+pgx.Identifier{anIndexName(t.Type, "event")}.Sanitize()+" on "+name+" (_event, _at)")
			if len(t.Scope) > 0 {
				// The entities' current scope fields (compiler plan 0029), by id.
				st := scopeTable(tenant, t.Type)
				stmts = append(stmts, "create table if not exists "+st+" (id "+kindType(t.ID)+" primary key, _version bigint not null)")
				adds := make([]string, len(t.Scope))
				for i, c := range t.Scope {
					adds[i] = "add column if not exists " + pgx.Identifier{"@" + c.Name}.Sanitize() + " " + columnType(c)
				}
				stmts = append(stmts, "alter table "+st+" "+strings.Join(adds, ", "))
			}
		}
		for _, r := range l.Rollups {
			stmts = append(stmts, rollupDDL(tenant, &r)...)
		}
		// One round trip for the tenant's statements, in order.
		batch := &pgx.Batch{}
		for _, q := range stmts {
			batch.Queue(q)
		}
		br := s.pool.SendBatch(ctx, batch)
		for _, q := range stmts {
			if _, err := br.Exec(); err != nil {
				br.Close()
				return fmt.Errorf("analytics: %s: %w", q, err)
			}
		}
		if err := br.Close(); err != nil {
			return fmt.Errorf("analytics: %w", err)
		}
	}
	return nil
}

// rollupTable keeps a rollup's groups; rollupDistinct a distinct count's
// values per group.
func rollupTable(t port.Tenant, name string) string {
	return pgx.Identifier{analyticsSchema(t), "@R:" + name}.Sanitize()
}

func rollupDistinct(t port.Tenant, name, measure string) string {
	return pgx.Identifier{analyticsSchema(t), "@R:" + name + ":" + measure}.Sanitize()
}

func rollupKeys(r *port.RollupTable) []string {
	var out []string
	for _, k := range r.Keys {
		out = append(out, pgx.Identifier{k.Name}.Sanitize())
	}
	return out
}

// rollupDDL creates a rollup's tables: its groups unique by their keys (a
// none key is a key like any other), a distinct count's values unique per
// group.
func rollupDDL(tenant port.Tenant, r *port.RollupTable) []string {
	main := rollupTable(tenant, r.Name)
	var cols []string
	for _, k := range r.Keys {
		cols = append(cols, pgx.Identifier{k.Name}.Sanitize()+" "+kindType(k.Kind))
	}
	keys := strings.Join(rollupKeys(r), ", ")
	stmts := []string{"create table if not exists " + main + " (" + strings.Join(cols, ", ") + ")"}
	for _, m := range r.Measures {
		if m.Func == port.AggCountDistinct {
			d := rollupDistinct(tenant, r.Name, m.Name)
			stmts = append(stmts, "create table if not exists "+d+" ("+strings.Join(cols, ", ")+", v "+kindType(m.Kind)+")",
				"create unique index if not exists "+pgx.Identifier{anIndexName(r.Name+"_"+m.Name, "d")}.Sanitize()+" on "+d+" ("+keys+", v) nulls not distinct")
			continue
		}
		t := kindType(m.Kind)
		if m.Func == port.AggCount {
			t = "bigint"
		}
		stmts = append(stmts, "alter table "+main+" add column if not exists "+pgx.Identifier{m.Name}.Sanitize()+" "+t)
	}
	stmts = append(stmts, "create unique index if not exists "+pgx.Identifier{anIndexName(r.Name, "keys")}.Sanitize()+" on "+main+" ("+keys+") nulls not distinct")
	return stmts
}

// queueRollup adds a batch's deltas to a rollup: counts and sums added,
// the least minimum, the greatest maximum, a distinct count's new values.
func queueRollup(batch *pgx.Batch, d port.RollupDeltas) {
	r := d.Rollup
	main := rollupTable(d.Tenant, r.Name)
	cols := rollupKeys(r)
	var set []string
	var measures []int
	for i, m := range r.Measures {
		if m.Func == port.AggCountDistinct {
			continue
		}
		n := pgx.Identifier{m.Name}.Sanitize()
		cols = append(cols, n)
		measures = append(measures, i)
		switch m.Func {
		case port.AggCount, port.AggSum:
			set = append(set, n+" = coalesce("+main+"."+n+", 0) + coalesce(excluded."+n+", 0)")
		case port.AggMin:
			set = append(set, n+" = least("+main+"."+n+", excluded."+n+")")
		case port.AggMax:
			set = append(set, n+" = greatest("+main+"."+n+", excluded."+n+")")
		}
	}
	ph := make([]string, len(cols))
	for i := range ph {
		ph[i] = "$" + strconv.Itoa(i+1)
	}
	q := "insert into " + main + " (" + strings.Join(cols, ", ") + ") values (" + strings.Join(ph, ", ") + ") on conflict (" +
		strings.Join(rollupKeys(r), ", ") + ") do update set " + strings.Join(append(set, rollupKeys(r)[0]+" = excluded."+rollupKeys(r)[0]), ", ")
	nk := len(r.Keys)
	for _, g := range d.Groups {
		args := make([]any, 0, len(cols))
		for i, k := range r.Keys {
			args = append(args, sqlValue(k.Kind, false, g[i]))
		}
		for _, i := range measures {
			m := r.Measures[i]
			args = append(args, sqlValue(m.Kind, false, g[nk+i]))
		}
		batch.Queue(q, args...)
		for i, m := range r.Measures {
			if m.Func != port.AggCountDistinct {
				continue
			}
			values, _ := g[nk+i].([]port.Scalar)
			dq := "insert into " + rollupDistinct(d.Tenant, r.Name, m.Name) + " (" + strings.Join(rollupKeys(r), ", ") + ", v) values ("
			for j := range nk + 1 {
				if j > 0 {
					dq += ", "
				}
				dq += "$" + strconv.Itoa(j+1)
			}
			dq += ") on conflict do nothing"
			for _, v := range values {
				dargs := append(append([]any(nil), args[:nk]...), sqlValue(m.Kind, false, v))
				batch.Queue(dq, dargs...)
			}
		}
	}
}

// anIndexName is an analytics index's name: PostgreSQL keeps 63 bytes of it.
func anIndexName(typ, what string) string {
	n := strings.ToLower(strings.ReplaceAll(typ, ".", "_")) + "_" + what
	if len(n) > 60 {
		n = n[:60]
	}
	return n
}

// AppendAnalytics writes a batch's rows and the tenants' positions in one
// transaction; a row already written is skipped.
func (s *Store) AppendAnalytics(ctx context.Context, b *port.AnalyticsBatch) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, rows := range b.Rows {
			queueRows(batch, rows)
		}
		for _, sr := range b.Scopes {
			queueScopes(batch, sr)
		}
		for _, d := range b.Rollups {
			queueRollup(batch, d)
		}
		for tenant, pos := range b.Applied {
			batch.Queue("insert into "+pgx.Identifier{analyticsSchema(tenant), "_applied"}.Sanitize()+
				" (pos) values ($1) on conflict (one) do update set pos = greatest(excluded.pos, "+pgx.Identifier{analyticsSchema(tenant), "_applied"}.Sanitize()+".pos)", int64(pos))
		}
		return tx.SendBatch(ctx, batch).Close()
	})
}

// queueRows inserts rows of one table, a statement per row.
func queueRows(batch *pgx.Batch, rows port.AnalyticsRows) {
	cols := []string{"_pos", "_seq", "_event", "_id", "_at", "_by"}
	for _, c := range rows.Table.Columns {
		cols = append(cols, pgx.Identifier{c.Name}.Sanitize())
	}
	ph := make([]string, len(cols))
	for i := range ph {
		ph[i] = "$" + strconv.Itoa(i+1)
	}
	q := "insert into " + anTable(rows.Tenant, rows.Table.Type) + " (" + strings.Join(cols, ", ") + ") values (" + strings.Join(ph, ", ") +
		") on conflict do nothing"
	for _, r := range rows.Rows {
		var by any
		if r.By != "" {
			by = r.By
		}
		args := []any{int64(r.Position), r.Seq, r.Event, sqlValue(rows.Table.ID, false, r.ID), r.At, by}
		for i, c := range rows.Table.Columns {
			var v port.Scalar
			if i < len(r.Values) {
				v = r.Values[i]
			}
			args = append(args, sqlValue(c.Kind, c.List, v))
		}
		batch.Queue(q, args...)
	}
}

// sqlValue is a scalar as pgx encodes it into its column.
func sqlValue(k port.AnalyticsKind, list bool, v port.Scalar) any {
	if v == nil {
		return nil
	}
	if list {
		items, _ := v.([]port.Scalar)
		out := make([]any, len(items))
		for i, x := range items {
			out[i] = sqlValue(k, false, x)
		}
		return out
	}
	switch k {
	case port.ADecimal:
		if s, ok := v.(string); ok {
			var n pgtype.Numeric
			if err := n.Scan(s); err == nil {
				return n
			}
		}
	case port.AUUID:
		if u, ok := v.([16]byte); ok {
			return pgtype.UUID{Bytes: u, Valid: true}
		}
	case port.ADate:
		if t, ok := v.(time.Time); ok {
			return pgtype.Date{Time: t, Valid: true}
		}
	}
	return v
}

// AnalyticsApplied is the position a tenant's rows were written up to.
func (s *Store) AnalyticsApplied(ctx context.Context, tenant port.Tenant) (port.Position, error) {
	var pos int64
	err := s.pool.QueryRow(ctx, "select pos from "+pgx.Identifier{analyticsSchema(tenant), "_applied"}.Sanitize()).Scan(&pos)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, nil
	}
	return port.Position(pos), err
}

// ReplaceAnalytics drops a tenant's rows of the layout's types and writes
// the rows anew in one transaction.
func (s *Store) ReplaceAnalytics(ctx context.Context, tenant port.Tenant, l *port.AnalyticsLayout, rows []port.AnalyticsRows, scopes []port.ScopeRows, rollups []port.RollupDeltas, upto port.Position) error {
	if err := s.EnsureAnalytics(ctx, l, []port.Tenant{tenant}); err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		for _, t := range l.Tables {
			if _, err := tx.Exec(ctx, "truncate "+anTable(tenant, t.Type)); err != nil {
				return err
			}
		}
		for _, t := range l.Tables {
			if len(t.Scope) > 0 {
				if _, err := tx.Exec(ctx, "truncate "+scopeTable(tenant, t.Type)); err != nil {
					return err
				}
			}
		}
		batch := &pgx.Batch{}
		for _, r := range rows {
			queueRows(batch, r)
		}
		for _, sr := range scopes {
			queueScopes(batch, sr)
		}
		for _, r := range l.Rollups {
			batch.Queue("truncate " + rollupTable(tenant, r.Name))
			for _, m := range r.Measures {
				if m.Func == port.AggCountDistinct {
					batch.Queue("truncate " + rollupDistinct(tenant, r.Name, m.Name))
				}
			}
		}
		for _, d := range rollups {
			queueRollup(batch, d)
		}
		app := pgx.Identifier{analyticsSchema(tenant), "_applied"}.Sanitize()
		batch.Queue("insert into "+app+" (pos) values ($1) on conflict (one) do update set pos = excluded.pos", int64(upto))
		return tx.SendBatch(ctx, batch).Close()
	})
}

// Aggregate runs an aggregate search: the groups computed by PostgreSQL,
// sorted by the sort keys, then the keys, and paged by offset.
func (s *Store) Aggregate(ctx context.Context, tenant port.Tenant, q *port.AggQuery) (*port.AggResult, error) {
	b := &aggSQL{q: q}
	sql, err := b.build(tenant)
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, sql, b.args...)
	if err != nil {
		return nil, fmt.Errorf("analytics: %w", err)
	}
	defer rows.Close()
	kinds := append([]port.AnalyticsKind(nil), q.KeyKinds...)
	for _, f := range q.Aggs {
		kinds = append(kinds, aggKind(f))
	}
	res := &port.AggResult{}
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return nil, err
		}
		g := make([]port.Scalar, len(kinds))
		for i := range kinds {
			if g[i], err = scalarOf(kinds[i], vals[i]); err != nil {
				return nil, fmt.Errorf("analytics: value %d: %w", i, err)
			}
		}
		res.Groups = append(res.Groups, g)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if q.Page && len(res.Groups) > q.Size {
		res.Groups = res.Groups[:q.Size]
		res.Next = "o:" + strconv.Itoa(b.offset+q.Size)
	}
	return res, nil
}

// aggKind is the kind of an aggregate's values.
func aggKind(f port.AggFn) port.AnalyticsKind {
	switch f.Func {
	case port.AggCount, port.AggCountDistinct:
		return port.AInt
	case port.AggAvg:
		if f.Kind == port.ADecimal || f.Kind == port.ADuration {
			return f.Kind
		}
		return port.AFloat
	}
	return f.Kind
}

// scalarOf is a value pgx read as a scalar of its kind.
func scalarOf(k port.AnalyticsKind, v any) (port.Scalar, error) {
	if v == nil {
		return nil, nil
	}
	switch k {
	case port.AInt, port.ADuration, port.ATime:
		switch n := v.(type) {
		case int64:
			return n, nil
		case int32:
			return int64(n), nil
		case float64:
			return int64(n), nil
		case pgtype.Numeric:
			i, err := n.Int64Value()
			return i.Int64, err
		}
	case port.AFloat:
		switch n := v.(type) {
		case float64:
			return n, nil
		case pgtype.Numeric:
			f, err := n.Float64Value()
			return f.Float64, err
		}
	case port.ADecimal:
		switch n := v.(type) {
		case pgtype.Numeric:
			return numericText(n), nil
		case int64:
			return strconv.FormatInt(n, 10), nil
		}
	case port.AString, port.AEnum:
		if s, ok := v.(string); ok {
			return s, nil
		}
	case port.ABool:
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case port.AUUID:
		if u, ok := v.([16]byte); ok {
			return u, nil
		}
	case port.ADate, port.ATimestamp:
		if t, ok := v.(time.Time); ok {
			return t.UTC(), nil
		}
	}
	return nil, fmt.Errorf("a %T for kind %d", v, k)
}

// numericText is a numeric's digits.
func numericText(n pgtype.Numeric) string {
	if !n.Valid || n.Int == nil {
		return "0"
	}
	r := new(big.Rat).SetInt(n.Int)
	if n.Exp > 0 {
		r.Mul(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(n.Exp)), nil)))
	} else if n.Exp < 0 {
		r.Quo(r, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(-n.Exp)), nil)))
	}
	return r.FloatString(18)
}

// aggSQL builds an aggregate search's statement and its arguments.
type aggSQL struct {
	q      *port.AggQuery
	args   []any
	offset int
}

func (b *aggSQL) arg(v any) string {
	b.args = append(b.args, v)
	return "$" + strconv.Itoa(len(b.args))
}

func (b *aggSQL) build(tenant port.Tenant) (string, error) {
	if b.q.Rollup != nil {
		sql, err := b.rollupGroups(tenant)
		if err != nil || b.q.Totals {
			return sql, err
		}
		return b.tail(sql)
	}
	q := b.q
	var sel, group []string
	for i, k := range q.Keys {
		x, err := b.expr(k)
		if err != nil {
			return "", err
		}
		sel = append(sel, x+" as k"+strconv.Itoa(i))
		group = append(group, strconv.Itoa(i+1))
	}
	for i, f := range q.Aggs {
		x, err := b.agg(f)
		if err != nil {
			return "", err
		}
		sel = append(sel, x+" as a"+strconv.Itoa(i))
	}
	if len(sel) == 0 {
		sel = append(sel, "1")
	}
	var where []string
	if q.Event != "" {
		where = append(where, "_event = "+b.arg(q.Event))
	}
	if q.Where != nil {
		x, err := b.expr(q.Where)
		if err != nil {
			return "", err
		}
		where = append(where, "coalesce("+x+", false)")
	}
	from := anTable(tenant, q.Table.Type)
	if q.Scope != nil {
		// The caller's scopes over the entities' current fields.
		x, err := b.expr(q.Scope)
		if err != nil {
			return "", err
		}
		from += " join " + scopeTable(tenant, q.Table.Type) + " on " + scopeTable(tenant, q.Table.Type) + ".id = _id"
		where = append(where, "coalesce("+x+", false)")
	}
	sql := "select " + strings.Join(sel, ", ") + " from " + from
	if len(where) > 0 {
		sql += " where " + strings.Join(where, " and ")
	}
	if !q.Totals && len(group) > 0 {
		sql += " group by " + strings.Join(group, ", ")
	}
	if q.Totals {
		return sql, nil
	}
	return b.tail(sql)
}

// tail filters, orders and pages the groups of sql: the groups' condition
// and order read the keys and the aggregates by their names.
func (b *aggSQL) tail(sql string) (string, error) {
	q := b.q
	sql = "select * from (" + sql + ") g"
	if q.Having != nil {
		x, err := b.expr(q.Having)
		if err != nil {
			return "", err
		}
		sql += " where coalesce(" + x + ", false)"
	}
	var order []string
	for _, k := range q.Sort {
		col := "k" + strconv.Itoa(k.Index)
		if k.Agg {
			col = "a" + strconv.Itoa(k.Index)
		}
		if k.Desc {
			order = append(order, col+" desc nulls first")
		} else {
			order = append(order, col+" asc nulls last")
		}
	}
	for i := range q.Keys {
		order = append(order, "k"+strconv.Itoa(i)+" asc nulls last")
	}
	if len(order) > 0 {
		sql += " order by " + strings.Join(order, ", ")
	}
	switch {
	case q.Page:
		if q.Cursor != "" {
			n, err := strconv.Atoi(strings.TrimPrefix(q.Cursor, "o:"))
			if err != nil || n < 0 {
				return "", errors.New("analytics: an invalid cursor")
			}
			b.offset = n
		}
		sql += " limit " + strconv.Itoa(q.Size+1) + " offset " + strconv.Itoa(b.offset)
	case q.Limit > 0:
		sql += " limit " + strconv.Itoa(q.Limit)
	case q.Stream:
	default:
		sql += " limit 101" // more than 100 groups is the engine's error
	}
	return sql, nil
}

// agg is an aggregate's SQL.
func (b *aggSQL) agg(f port.AggFn) (string, error) {
	filter := ""
	if f.If != nil {
		x, err := b.expr(f.If)
		if err != nil {
			return "", err
		}
		filter = " filter (where coalesce(" + x + ", false))"
	}
	if f.Func == port.AggCount {
		return "count(*)" + filter, nil
	}
	x, err := b.expr(f.Arg)
	if err != nil {
		return "", err
	}
	switch f.Func {
	case port.AggSum:
		s := "sum(" + x + ")" + filter
		switch f.Kind {
		case port.AInt, port.ADuration:
			return "coalesce(" + s + ", 0)::bigint", nil
		case port.AFloat:
			return "coalesce(" + s + ", 0)::double precision", nil
		}
		return "coalesce(" + s + ", 0)", nil
	case port.AggAvg:
		s := "avg(" + x + ")" + filter
		switch f.Kind {
		case port.ADecimal:
			return "round(" + s + ", 18)", nil
		case port.ADuration:
			return "trunc(" + s + ")::bigint", nil
		}
		return s + "::double precision", nil
	case port.AggMin:
		return "min(" + x + ")" + filter, nil
	case port.AggMax:
		return "max(" + x + ")" + filter, nil
	case port.AggCountDistinct:
		return "count(distinct " + x + ")" + filter, nil
	case port.AggQuantile:
		return "percentile_disc(" + strconv.FormatFloat(f.Q, 'g', -1, 64) + ") within group (order by " + x + ")" + filter, nil
	}
	return "", fmt.Errorf("analytics: aggregate %d", f.Func)
}

var aggBinary = map[port.AggOp]string{
	port.AggAdd: "+", port.AggSub: "-", port.AggMul: "*", port.AggEq: "=", port.AggNe: "<>",
	port.AggLt: "<", port.AggLe: "<=", port.AggGt: ">", port.AggGe: ">=", port.AggAnd: "and", port.AggOr: "or",
}

// expr is an expression's SQL.
func (b *aggSQL) expr(e *port.AggExpr) (string, error) {
	switch e.Op {
	case port.AggColumn:
		if b.q.Rollup != nil {
			// A rollup's key or measure.
			if _, _, ok := b.q.Rollup.Column(e.Column); !ok {
				return "", fmt.Errorf("analytics: rollup %s has no column %s", b.q.Rollup.Name, e.Column)
			}
			return pgx.Identifier{e.Column}.Sanitize(), nil
		}
		switch e.Column {
		case "id":
			return "_id", nil
		case "event":
			return "_event", nil
		case "committedAt":
			return "_at", nil
		case "committedBy":
			return "_by", nil
		}
		if strings.HasPrefix(e.Column, "@") {
			if b.q.Table.ScopeColumn(e.Column[1:]) == nil {
				return "", fmt.Errorf("analytics: no scope field %s", e.Column[1:])
			}
			return pgx.Identifier{e.Column}.Sanitize(), nil
		}
		if b.q.Table.Column(e.Column) == nil {
			return "null", nil // no event of the type has the field yet
		}
		return pgx.Identifier{e.Column}.Sanitize(), nil
	case port.AggValue:
		if e.Values != nil {
			return b.arg(sqlValue(e.Kind, true, port.Scalar(e.Values))) + "::" + kindType(e.Kind) + "[]", nil
		}
		return b.arg(sqlValue(e.Kind, false, e.Value)) + "::" + kindType(e.Kind), nil
	case port.AggKey:
		return "k" + strconv.Itoa(e.Index), nil
	case port.AggAgg:
		return "a" + strconv.Itoa(e.Index), nil
	}
	args := make([]string, len(e.Args))
	for i, a := range e.Args {
		x, err := b.expr(a)
		if err != nil {
			return "", err
		}
		args[i] = x
	}
	switch e.Op {
	case port.AggNot:
		return "(not " + args[0] + ")", nil
	case port.AggNeg:
		return "(-" + args[0] + ")", nil
	case port.AggIsNone:
		return "(" + args[0] + " is null)", nil
	case port.AggString:
		return "(" + args[0] + ")::text", nil
	case port.AggCoalesce:
		return "coalesce(" + args[0] + ", " + args[1] + ")", nil
	case port.AggIn:
		return "(" + args[0] + " = any(" + args[1] + "))", nil
	case port.AggDiv:
		return "(" + args[0] + " / nullif(" + args[1] + ", 0))", nil
	case port.AggDateIn:
		return "((" + args[0] + " at time zone " + args[1] + ")::date)", nil
	case port.AggHourIn:
		return "(extract(hour from " + args[0] + " at time zone " + args[1] + ")::bigint)", nil
	case port.AggWeekIn:
		return "(date_trunc('week', " + args[0] + " at time zone " + args[1] + ")::date)", nil
	case port.AggMonthIn:
		return "(date_trunc('month', " + args[0] + " at time zone " + args[1] + ")::date)", nil
	}
	if op, ok := aggBinary[e.Op]; ok {
		return "(" + args[0] + " " + op + " " + args[1] + ")", nil
	}
	return "", fmt.Errorf("analytics: operation %d", e.Op)
}

// AggregateStream runs a stream's search: the rows as PostgreSQL sends
// them, each passed on before the next is read, so a slow reader leaves
// the answer in the connection, not in memory.
func (s *Store) AggregateStream(ctx context.Context, tenant port.Tenant, q *port.AggQuery, fn func(group []port.Scalar) error) error {
	b := &aggSQL{q: q}
	sql, err := b.build(tenant)
	if err != nil {
		return err
	}
	rows, err := s.pool.Query(ctx, sql, b.args...)
	if err != nil {
		return fmt.Errorf("analytics: %w", err)
	}
	defer rows.Close()
	kinds := append([]port.AnalyticsKind(nil), q.KeyKinds...)
	for _, f := range q.Aggs {
		kinds = append(kinds, aggKind(f))
	}
	g := make([]port.Scalar, len(kinds))
	for rows.Next() {
		vals, err := rows.Values()
		if err != nil {
			return err
		}
		for i := range kinds {
			if g[i], err = scalarOf(kinds[i], vals[i]); err != nil {
				return fmt.Errorf("analytics: value %d: %w", i, err)
			}
		}
		if err := fn(g); err != nil {
			return err
		}
	}
	return rows.Err()
}

var _ port.AnalyticsBI = (*Store)(nil)

// EnsureBIUser gives a tenant's BI a login of its own that reads its
// schema alone (compiler plan 0047, D11).
func (s *Store) EnsureBIUser(ctx context.Context, tenant port.Tenant, password string) (string, error) {
	if strings.ContainsAny(password, "'\\") || password == "" {
		return "", errors.New("analytics: a password of letters and digits")
	}
	sch := analyticsSchema(tenant)
	user := sch + "_bi"
	role := pgx.Identifier{user}.Sanitize()
	schema := pgx.Identifier{sch}.Sanitize()
	stmts := []string{
		`do $$ begin if not exists (select 1 from pg_roles where rolname = '` + user + `') then create role ` + role + ` login; end if; end $$`,
		"alter role " + role + " login password '" + password + "' nosuperuser nocreatedb nocreaterole nobypassrls",
		"create schema if not exists " + schema,
		"grant usage on schema " + schema + " to " + role,
		"grant select on all tables in schema " + schema + " to " + role,
		"alter default privileges in schema " + schema + " grant select on tables to " + role,
	}
	for _, q := range stmts {
		if _, err := s.pool.Exec(ctx, q); err != nil {
			return "", fmt.Errorf("analytics: %w", err)
		}
	}
	return user, nil
}

// rollupGroups is a read of a rollup (A7): its groups re-grouped — counts
// and sums added, minimums and maximums taken — and each distinct count
// from its values, joined by the keys.
func (b *aggSQL) rollupGroups(tenant port.Tenant) (string, error) {
	q, r := b.q, b.q.Rollup
	var keys, on []string
	for i, k := range q.Keys {
		x, err := b.expr(k)
		if err != nil {
			return "", err
		}
		keys = append(keys, x+" as k"+strconv.Itoa(i))
		on = append(on, "m.k"+strconv.Itoa(i)+" is not distinct from %[1]s.k"+strconv.Itoa(i))
	}
	where := ""
	if q.Where != nil {
		x, err := b.expr(q.Where)
		if err != nil {
			return "", err
		}
		where = " where coalesce(" + x + ", false)"
	}
	group := ""
	if len(keys) > 0 {
		var g []string
		for i := range keys {
			g = append(g, "k"+strconv.Itoa(i))
		}
		group = " group by " + strings.Join(g, ", ")
	}
	sel := append([]string(nil), keys...)
	outer := []string{}
	for i := range keys {
		outer = append(outer, "m.k"+strconv.Itoa(i))
	}
	var joins string
	for i, f := range q.Aggs {
		name := "a" + strconv.Itoa(i)
		if f.Func == port.AggCountDistinct {
			col, ok := f.Arg.Column, f.Arg != nil && f.Arg.Op == port.AggColumn
			if !ok {
				return "", errors.New("analytics: a rollup's distinct count reads its measure")
			}
			d := "d" + strconv.Itoa(i)
			sub := "select " + strings.Join(append(append([]string(nil), keys...), "count(distinct v) as c"), ", ") + " from " +
				rollupDistinct(tenant, r.Name, col) + where + group
			cond := "true"
			if len(on) > 0 {
				cond = fmt.Sprintf(strings.Join(on, " and "), d)
			}
			joins += " left join (" + sub + ") " + d + " on " + cond
			outer = append(outer, "coalesce("+d+".c, 0) as "+name)
			continue
		}
		x, err := b.rollupAgg(f)
		if err != nil {
			return "", err
		}
		sel = append(sel, x+" as "+name)
		outer = append(outer, "m."+name)
	}
	if len(sel) == 0 {
		sel = append(sel, "1 as one")
	}
	main := "select " + strings.Join(sel, ", ") + " from " + rollupTable(tenant, r.Name) + where + group
	return "select " + strings.Join(outer, ", ") + " from (" + main + ") m" + joins, nil
}

// rollupAgg is an aggregate over a rollup's groups.
func (b *aggSQL) rollupAgg(f port.AggFn) (string, error) {
	if f.Func == port.AggCount {
		return "count(*)", nil
	}
	x, err := b.expr(f.Arg)
	if err != nil {
		return "", err
	}
	switch f.Func {
	case port.AggSum:
		if f.Kind == port.AInt || f.Kind == port.ADuration {
			return "coalesce(sum(" + x + "), 0)::bigint", nil
		}
		return "coalesce(sum(" + x + "), 0)", nil
	case port.AggMin:
		return "min(" + x + ")", nil
	case port.AggMax:
		return "max(" + x + ")", nil
	}
	return "", fmt.Errorf("analytics: aggregate %d over a rollup", f.Func)
}
