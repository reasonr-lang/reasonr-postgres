package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/reasonr-lang/reasonr-engine/port"
)

var _ port.TelemetryStore = (*Store)(nil)

// TelemetrySwitches returns the run-time switches from rt_telemetry (port.TelemetryStore).
func (s *Store) TelemetrySwitches(ctx context.Context) ([]port.TelemetrySwitch, error) {
	if err := s.runtimeTables(ctx); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `select key, tenant, context, method, value, expires from rt_telemetry order by key, tenant, context, method`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (port.TelemetrySwitch, error) {
		var sw port.TelemetrySwitch
		var tenant string
		var exp *time.Time
		err := r.Scan(&sw.Key, &tenant, &sw.Scope.Context, &sw.Scope.Method, &sw.Value, &exp)
		sw.Scope.Tenant = port.Tenant(tenant)
		if exp != nil {
			sw.Expires = exp.UTC()
		}
		return sw, err
	})
}

// ChangeTelemetry sets or resets switches and writes the change to
// rt_telemetry_log in one transaction (port.TelemetryStore).
func (s *Store) ChangeTelemetry(ctx context.Context, c port.TelemetryChange) error {
	if err := s.runtimeTables(ctx); err != nil {
		return err
	}
	sc := c.Scope
	var exp *time.Time
	if !c.Expires.IsZero() {
		exp = &c.Expires
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		switch {
		case c.Reset && c.Key == "":
			_, err = tx.Exec(ctx, `delete from rt_telemetry where tenant = $1 and context = $2 and method = $3`,
				string(sc.Tenant), sc.Context, sc.Method)
		case c.Reset:
			_, err = tx.Exec(ctx, `delete from rt_telemetry where key = $1 and tenant = $2 and context = $3 and method = $4`,
				c.Key, string(sc.Tenant), sc.Context, sc.Method)
		default:
			_, err = tx.Exec(ctx, `insert into rt_telemetry (key, tenant, context, method, value, expires) values ($1, $2, $3, $4, $5, $6)
				on conflict (key, tenant, context, method) do update set value = excluded.value, expires = excluded.expires`,
				c.Key, string(sc.Tenant), sc.Context, sc.Method, c.Value, exp)
		}
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `insert into rt_telemetry_log (at, by, key, tenant, context, method, value, old, reset, expires)
			values ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`, c.At, c.By, c.Key, string(sc.Tenant), sc.Context, sc.Method, c.Value, c.Old, c.Reset, exp)
		return err
	})
}

// TelemetryLog returns the switches' journal (port.TelemetryStore).
func (s *Store) TelemetryLog(ctx context.Context) ([]port.TelemetryChange, error) {
	if err := s.runtimeTables(ctx); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `select at, by, key, tenant, context, method, value, old, reset, expires from rt_telemetry_log order by id`)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(r pgx.CollectableRow) (port.TelemetryChange, error) {
		var c port.TelemetryChange
		var tenant string
		var exp *time.Time
		err := r.Scan(&c.At, &c.By, &c.Key, &tenant, &c.Scope.Context, &c.Scope.Method, &c.Value, &c.Old, &c.Reset, &exp)
		c.Scope.Tenant, c.At = port.Tenant(tenant), c.At.UTC()
		if exp != nil {
			c.Expires = exp.UTC()
		}
		return c, err
	})
}
