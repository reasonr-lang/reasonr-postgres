package postgres

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/porttest"
)

// TestUniqueDuplicates: a unique index added over rows with repeated keys
// is refused with the repeated values listed, and the schema does not
// change: the transaction rolls back whole.
func TestUniqueDuplicates(t *testing.T) {
	ctx := context.Background()
	s := New(testPool(t, false), Options{})
	l := porttest.Layout()
	for i := range l.Tables {
		l.Tables[i].Indexes = nil
	}
	if err := s.EnsureSchema(ctx, l, []port.Tenant{porttest.T1}, keep); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, porttest.T1, write(order(1, 0, "SAME"), order(2, 0, "SAME"))); err != nil {
		t.Fatal(err)
	}
	l = porttest.Layout()
	l.Schema = []byte(`{"model":"shop","version":2}`)
	err := s.EnsureSchema(ctx, l, []port.Tenant{porttest.T1}, keep)
	var se *SchemaError
	if !errors.As(err, &se) || !strings.Contains(err.Error(), `t1: \x53414d45 (2 rows)`) {
		t.Fatalf("want an error with the repeats: %v", err)
	}
	var n int
	if err := s.pool.QueryRow(ctx, "select count(*) from rt_schema_versions").Scan(&n); err != nil || n != 1 {
		t.Fatalf("schema versions %d: %v", n, err)
	}
}

// TestPlanSchema: the plan of a schema change lists its statements, a
// row's repeated statement once with its count, and changes nothing: the
// tables it would create are not there after it; the change then made
// lists nothing more to do, and blocks no write.
func TestPlanSchema(t *testing.T) {
	ctx := context.Background()
	pool := testPool(t, false)
	s := New(pool, Options{})
	l := porttest.Layout()
	plan, err := s.PlanSchema(ctx, l, []port.Tenant{porttest.T1}, keep)
	if err != nil {
		t.Fatal(err)
	}
	creates := 0
	for _, step := range plan.Steps {
		if strings.HasPrefix(strings.ToLower(step.Statement), "create table") {
			creates++
		}
		if step.Times < 1 {
			t.Errorf("a step ran %d times: %s", step.Times, step.Statement)
		}
	}
	if creates == 0 {
		t.Fatalf("no table in the plan: %+v", plan.Steps)
	}
	var n int
	if err := pool.QueryRow(ctx, "select count(*) from information_schema.tables where table_schema = current_schema() and table_name not like 'rt\\_%'").Scan(&n); err != nil || n != 0 {
		t.Fatalf("the plan made %d tables (%v)", n, err)
	}
	if err := s.EnsureSchema(ctx, l, []port.Tenant{porttest.T1}, keep); err != nil {
		t.Fatal(err)
	}
	again, err := s.PlanSchema(ctx, l, []port.Tenant{porttest.T1}, keep)
	if err != nil {
		t.Fatal(err)
	}
	for _, step := range again.Steps {
		if strings.HasPrefix(strings.ToLower(step.Statement), "create table") {
			t.Errorf("made already, planned again: %s", step.Statement)
		}
		// Nothing to change takes no lock writes wait on (compiler plan
		// 0046): not the system tables', not a personal table's.
		if len(step.Blocks) > 0 {
			t.Errorf("a migration changing nothing blocks writes: %s %+v", step.Statement, step.Blocks)
		}
	}
}

// TestIndexesOnRows: an index added to a table that has rows is built
// concurrently after the migration's transaction (compiler plan 0046), so
// writes do not wait for it; a build an earlier attempt left invalid is
// dropped and built again, valid.
func TestIndexesOnRows(t *testing.T) {
	ctx := context.Background()
	s := New(testPool(t, false), Options{})
	bare := porttest.Layout()
	for i := range bare.Tables {
		bare.Tables[i].Indexes = nil
	}
	if err := s.EnsureSchema(ctx, bare, []port.Tenant{porttest.T1}, keep); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, porttest.T1, write(order(1, 0, "A"), order(2, 0, "B"))); err != nil {
		t.Fatal(err)
	}
	full := porttest.Layout()
	full.Schema = []byte(`{"model":"shop","version":2}`)
	var ti *port.Table
	for i := range full.Tables {
		if len(full.Tables[i].Indexes) > 0 && !full.Tables[i].Projection {
			ti = &full.Tables[i]
			break
		}
	}
	if ti == nil {
		t.Fatal("the layout has no indexed entity")
	}
	name := indexName(ti, &ti.Indexes[0])
	// An interrupted concurrent build leaves its index invalid: one that
	// fails on repeated values does too.
	_, err := s.pool.Exec(ctx, "create unique index concurrently "+name+" on "+tableName(ti)+" ((1))")
	if err == nil {
		t.Fatal("the failing build succeeded")
	}
	if err := s.EnsureSchema(ctx, full, []port.Tenant{porttest.T1}, keep); err != nil {
		t.Fatal(err)
	}
	for _, ix := range ti.Indexes {
		var valid bool
		if err := s.pool.QueryRow(ctx, `select i.indisvalid from pg_class c join pg_index i on i.indexrelid = c.oid where c.relname = $1`,
			indexName(ti, &ix)).Scan(&valid); err != nil || !valid {
			t.Fatalf("index %s: valid %v, %v", indexName(ti, &ix), valid, err)
		}
	}
	if _, err := s.Commit(ctx, porttest.T1, write(order(3, 0, "C"))); err != nil {
		t.Fatalf("a write after the build: %v", err)
	}
}

// TestFinishKeys: a key column a migration adds on a table with rows is
// marked; rows the previous release writes during the rollout miss it,
// and reasonrd migrate --finish fills it again for every row, a page at a
// time, then clears the mark (compiler plan 0046).
func TestFinishKeys(t *testing.T) {
	ctx := context.Background()
	s := New(testPool(t, false), Options{})
	l := porttest.Layout()
	if err := s.EnsureSchema(ctx, l, []port.Tenant{porttest.T1}, keep); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, porttest.T1, write(order(1, 0, "A"), order(2, 0, "B"))); err != nil {
		t.Fatal(err)
	}
	orders := tableName(porttest.Orders)
	col := porttest.Orders.Keys[6].Name
	// The previous version had no such key: the column is dropped and the
	// next version adds it again.
	if _, err := s.pool.Exec(ctx, "alter table "+orders+" drop column "+col+" cascade"); err != nil {
		t.Fatal(err)
	}
	fill := func(_ context.Context, _ port.Tenant, _ *port.Table, r port.Row) (port.Row, bool, error) {
		r.Keys[6] = []byte(fmt.Sprintf("K%d", r.ID.([16]byte)[0]))
		return r, true, nil
	}
	l.Schema = []byte(`{"model":"shop","version":2}`)
	if err := s.EnsureSchema(ctx, l, []port.Tenant{porttest.T1}, fill); err != nil {
		t.Fatal(err)
	}
	var marked int
	if err := s.pool.QueryRow(ctx, "select count(*) from rt_pending_keys where tbl = $1", orders).Scan(&marked); err != nil || marked != 1 {
		t.Fatalf("the table is marked: %d %v", marked, err)
	}
	// The previous release, still running, writes a row without the key.
	if _, err := s.pool.Exec(ctx, "update "+orders+" set "+col+" = null where id = $1", [16]byte{2}); err != nil {
		t.Fatal(err)
	}
	n, err := s.FinishKeys(ctx, l, []port.Tenant{porttest.T1}, fill)
	if err != nil || n != 2 {
		t.Fatalf("finish: %d rows, %v", n, err)
	}
	var key []byte
	if err := s.pool.QueryRow(ctx, "select "+col+" from "+orders+" where id = $1", [16]byte{2}).Scan(&key); err != nil || string(key) != "K2" {
		t.Fatalf("the key after finish: %q %v", key, err)
	}
	if err := s.pool.QueryRow(ctx, "select count(*) from rt_pending_keys").Scan(&marked); err != nil || marked != 0 {
		t.Fatalf("the mark after finish: %d %v", marked, err)
	}
}

// TestPlanBlocks: the plan names the statements that make writes wait
// until the migration commits — a key column added to a table with rows
// takes its table's strongest lock, reads wait too — and lists apart what
// runs after the transaction without a lock writes wait on: the indexes
// built concurrently, the new key columns filled (compiler plan 0046).
func TestPlanBlocks(t *testing.T) {
	ctx := context.Background()
	s := New(testPool(t, false), Options{})
	full := porttest.Layout()
	full.Schema = []byte(`{"model":"shop","version":2}`)
	var ti *port.Table
	for i := range full.Tables {
		if len(full.Tables[i].Indexes) > 0 && len(full.Tables[i].Keys) > 0 && !full.Tables[i].Projection {
			ti = &full.Tables[i]
			break
		}
	}
	if ti == nil {
		t.Fatal("the layout has no indexed entity with key columns")
	}
	if err := s.EnsureSchema(ctx, porttest.Layout(), []port.Tenant{porttest.T1}, keep); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, porttest.T1, write(order(1, 0, "A"), order(2, 0, "B"))); err != nil {
		t.Fatal(err)
	}
	// The release before: the table without its indexes nor its last key.
	for _, ix := range ti.Indexes {
		if _, err := s.pool.Exec(ctx, "drop index "+indexName(ti, &ix)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.pool.Exec(ctx, "alter table "+tableName(ti)+" drop column "+ti.Keys[len(ti.Keys)-1].Name); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, "analyze "+tableName(ti)); err != nil {
		t.Fatal(err)
	}
	plan, err := s.PlanSchema(ctx, full, []port.Tenant{porttest.T1}, keep)
	if err != nil {
		t.Fatal(err)
	}
	var blocked []port.TableLock
	for _, st := range plan.Steps {
		if len(st.Blocks) > 0 && !strings.Contains(st.Statement, "add column") {
			t.Errorf("a statement blocking writes: %s %+v", st.Statement, st.Blocks)
		}
		blocked = append(blocked, st.Blocks...)
	}
	if len(blocked) != 1 || blocked[0].Table != tableName(ti) || !blocked[0].Reads {
		t.Fatalf("blocked %+v, want %s with its reads", blocked, tableName(ti))
	}
	var concurrently, fill bool
	for _, st := range plan.Later {
		concurrently = concurrently || strings.Contains(st.Statement, "index concurrently")
		fill = fill || strings.Contains(st.Statement, "the new key columns of "+tableName(ti))
	}
	if !concurrently || !fill {
		t.Fatalf("after the transaction: %+v", plan.Later)
	}
}
