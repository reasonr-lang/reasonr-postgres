package postgres

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/tycheg/reasonr-engine/port"
	"github.com/tycheg/reasonr-engine/port/porttest"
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
// lists nothing more to do.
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
