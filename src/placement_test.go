package postgres

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/reasonr-lang/reasonr-engine/port"
	"github.com/reasonr-lang/reasonr-engine/port/porttest"
)

// TestFence: a tenant held or moved (compiler plan 0047, A8) — the
// commits running when the fence is set end before it, none after it
// commits, its sequence numbers are refused too, the other tenants go on;
// the positions of another store are raised above; the keys move as
// wrapped; a dropped tenant keeps its fence.
func TestFence(t *testing.T) {
	ctx := context.Background()
	s := laid(t, Options{})
	var stop atomic.Bool
	var wg sync.WaitGroup
	var last sync.Map // the positions committed, by tenant
	for w := range 6 {
		tenant := porttest.T1
		if w%3 == 2 {
			tenant = porttest.T2
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; !stop.Load(); i++ {
				r := order(0, 0, fmt.Sprintf("w%d-%d", w, i))
				r.ID = [16]byte{byte(w), byte(i >> 16), byte(i >> 8), byte(i)}
				pos, err := s.Commit(ctx, tenant, write(r))
				switch {
				case err == nil:
					last.Store(pos, tenant)
				case errors.Is(err, port.ErrConflict):
				default:
					if _, held := port.MovedTo(err); !held || tenant != porttest.T1 {
						t.Errorf("tenant %s: %v", tenant, err)
						return
					}
					time.Sleep(time.Millisecond)
				}
			}
		}()
	}
	time.Sleep(100 * time.Millisecond)
	if err := s.Fence(ctx, porttest.T1, ""); err != nil {
		t.Fatal(err)
	}
	fencedAt, err := s.LastPosition(ctx)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	stop.Store(true)
	wg.Wait()
	after := 0
	last.Range(func(k, v any) bool {
		switch {
		case v.(port.Tenant) == porttest.T1 && k.(port.Position) > fencedAt:
			t.Errorf("a unit of the held tenant committed at %d, after the fence at %d", k, fencedAt)
		case v.(port.Tenant) == porttest.T2 && k.(port.Position) > fencedAt:
			after++
		}
		return true
	})
	if after == 0 {
		t.Error("the other tenant did not go on")
	}
	if _, err := s.NextSequence(ctx, porttest.T1, "Order", 1); err == nil {
		t.Error("a held tenant's sequence number")
	} else if _, held := port.MovedTo(err); !held || !port.Unavailable(err) {
		t.Errorf("a held tenant's sequence: %v", err)
	}
	if err := s.Fence(ctx, porttest.T1, "big"); err != nil {
		t.Fatal(err)
	}
	var moved *port.TenantMoved
	if _, err := s.Commit(ctx, porttest.T1, write(order(201, 0, "x1"))); !errors.As(err, &moved) || moved.To != "big" {
		t.Errorf("a moved tenant's commit: %v", err)
	}
	if f, err := s.Fenced(ctx); err != nil || len(f) != 1 || f[porttest.T1] != "big" {
		t.Errorf("fenced: %v %v", f, err)
	}

	// Another store numbers above.
	o := laid(t, Options{})
	if err := o.RaisePositions(ctx, fencedAt+1000); err != nil {
		t.Fatal(err)
	}
	if pos, err := o.Commit(ctx, porttest.T1, write(order(202, 0, "x2"))); err != nil || pos <= fencedAt+1000 {
		t.Errorf("the next position: %d %v", pos, err)
	}

	// The keys as wrapped.
	if _, err := s.CreateTenantKey(ctx, porttest.T2, []byte("tk")); err != nil {
		t.Fatal(err)
	}
	ref := port.SubjectRef{Type: "Customer", ID: `"c1"`}
	if _, err := s.CreateSubjectKey(ctx, porttest.T2, ref, []byte("k1")); err != nil {
		t.Fatal(err)
	}
	keys, err := s.AllSubjectKeys(ctx, porttest.T2)
	if err != nil || len(keys) != 1 {
		t.Fatalf("subject keys: %v %v", keys, err)
	}
	if err := o.PutKeys(ctx, porttest.T2, []byte("tk"), keys); err != nil {
		t.Fatal(err)
	}
	if err := o.PutKeys(ctx, porttest.T2, []byte("other"), []port.WrappedKey{{Subject: ref, Version: 1, Wrapped: nil}}); err != nil {
		t.Fatal(err)
	}
	if tk, _ := o.TenantKey(ctx, porttest.T2); string(tk) != "tk" {
		t.Errorf("the tenant key: %q", tk)
	}
	if got, _ := o.SubjectKeys(ctx, porttest.T2, []port.SubjectRef{ref}); len(got) != 1 || got[0].Wrapped != nil || got[0].Version != 1 {
		t.Errorf("the subject key after its tombstone: %+v", got)
	}

	// Dropped, the moved tenant stays refused.
	if err := s.DropTenant(ctx, porttest.T1); err != nil {
		t.Fatal(err)
	}
	if f, _ := s.Fenced(ctx); f[porttest.T1] != "big" {
		t.Error("the fence is dropped with the tenant")
	}
	if err := s.Unfence(ctx, porttest.T1); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, porttest.T1, write(order(203, 0, "x3"))); err != nil {
		t.Errorf("unfenced: %v", err)
	}
}

// TestContextFence: a bounded context held or moved (compiler plan 0050,
// C5) — a unit that changes its records is refused, the others commit; its
// types' sequence numbers are refused too; dropped, its rows go and its
// fence stays.
func TestContextFence(t *testing.T) {
	ctx := context.Background()
	s := laid(t, Options{})
	sales := func(r port.Row) *port.UnitRecord {
		u := write(r)
		u.Fences = []string{"Sales"}
		return u
	}
	if _, err := s.Commit(ctx, porttest.T1, sales(order(41, 0, "s1"))); err != nil {
		t.Fatal(err)
	}
	if n, err := s.NextSequence(ctx, porttest.T1, "Sales.Order", 5); err != nil || n != 1 {
		t.Fatalf("a sequence: %d %v", n, err)
	}
	fence := port.ContextFence("Sales")
	if err := s.Fence(ctx, fence, ""); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Commit(ctx, porttest.T1, sales(order(42, 0, "s2"))); !port.Unavailable(err) {
		t.Errorf("a held context's commit: %v", err)
	}
	if _, err := s.NextSequence(ctx, porttest.T1, "Sales.Order", 1); !port.Unavailable(err) {
		t.Errorf("a held context's sequence: %v", err)
	}
	if _, err := s.Commit(ctx, porttest.T1, write(order(43, 0, "o1"))); err != nil {
		t.Errorf("another context's commit: %v", err)
	}
	if _, err := s.NextSequence(ctx, porttest.T1, "Billing.Invoice", 1); err != nil {
		t.Errorf("another context's sequence: %v", err)
	}
	if err := s.Fence(ctx, fence, "own"); err != nil {
		t.Fatal(err)
	}
	var moved *port.TenantMoved
	if _, err := s.Commit(ctx, porttest.T2, sales(order(44, 0, "s3"))); !errors.As(err, &moved) || moved.To != "own" || moved.Tenant != fence {
		t.Errorf("a moved context's commit: %v", err)
	}
	if err := s.DropContext(ctx, porttest.T1, "Sales"); err != nil {
		t.Fatal(err)
	}
	if f, _ := s.Fenced(ctx); f[fence] != "own" {
		t.Error("the fence is dropped with the context")
	}
	if err := s.Unfence(ctx, fence); err != nil {
		t.Fatal(err)
	}
	if n, err := s.NextSequence(ctx, porttest.T1, "Sales.Order", 1); err != nil || n != 1 {
		t.Errorf("the dropped context's sequence: %d %v", n, err)
	}
}
