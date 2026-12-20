package postgres

import (
	"context"
	"testing"
	"time"

	"github.com/tycheg/reasonr-engine/port"
	"github.com/tycheg/reasonr-engine/port/porttest"
)

// TestCalls: the call journal (compiler plan 0051, G1) keeps a unit's call
// once, reads it by its position and by its entity newest first, and drops
// the calls past the retention.
func TestCalls(t *testing.T) {
	ctx := context.Background()
	s := laid(t, Options{})
	old := time.Now().Add(-100 * 24 * time.Hour).UTC().Truncate(time.Millisecond)
	now := time.Now().UTC().Truncate(time.Millisecond)
	call := func(pos port.Position, at time.Time) port.CallRecord {
		return port.CallRecord{Tenant: porttest.T1, Position: pos, Kind: "command", Type: "Sales.Order", ID: []byte(`"o1"`), Method: "Place",
			Args: []byte(`{"note":"x"}`), Sealed: []byte(`[{"field":"phone","subjects":[],"data":"AA=="}]`), At: at, By: "role admin", Meta: []byte(`{"now":"x"}`)}
	}
	if err := s.AppendCalls(ctx, []port.CallRecord{call(1, old), call(2, now), call(2, now)}); err != nil {
		t.Fatal(err)
	}
	got, err := s.ReadCalls(ctx, porttest.T1, port.CallQuery{Position: 2})
	if err != nil || len(got) != 1 || got[0].Method != "Place" || got[0].By != "role admin" || len(got[0].Sealed) == 0 {
		t.Fatalf("by position: %+v %v", got, err)
	}
	got, err = s.ReadCalls(ctx, porttest.T1, port.CallQuery{Type: "Sales.Order", ID: []byte(`"o1"`)})
	if err != nil || len(got) != 2 || got[0].Position != 2 {
		t.Fatalf("by entity: %+v %v", got, err)
	}
	if n, err := s.DropCalls(ctx, now.Add(-24*time.Hour)); err != nil || n != 1 {
		t.Fatalf("dropped %d: %v", n, err)
	}
	if got, _ := s.ReadCalls(ctx, porttest.T2, port.CallQuery{Position: 2}); len(got) != 0 {
		t.Error("another tenant reads the call")
	}
}
