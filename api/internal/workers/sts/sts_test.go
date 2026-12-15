package sts

import (
	"context"
	"io"
	"log/slog"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/thanderoy/ais-tracker/api/internal/testsupport"
)

func quietLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// seedTrack inserts a run of positions for one vessel from startAgo down to
// endAgo minutes ago (step 5 min) at a fixed point and speed.
func seedTrack(ctx context.Context, t *testing.T, pool *pgxpool.Pool, mmsi int64, startAgo, endAgo int, lon, lat, sog float64) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
INSERT INTO positions (mmsi, reported_at, received_at, source, lon, lat, sog)
SELECT $1, now() - make_interval(mins => g), now(), 'test', $4, $5, $6
FROM generate_series($2, $3, -5) g`,
		mmsi, startAgo, endAgo, lon, lat, sog); err != nil {
		t.Fatalf("seed track %d: %v", mmsi, err)
	}
}

func seedOne(ctx context.Context, t *testing.T, pool *pgxpool.Pool, mmsi int64, agoMin, lon, lat, sog float64) {
	t.Helper()
	if _, err := pool.Exec(ctx, `
INSERT INTO positions (mmsi, reported_at, received_at, source, lon, lat, sog)
VALUES ($1, now() - make_interval(mins => $2), now(), 'test', $3, $4, $5)`,
		mmsi, agoMin, lon, lat, sog); err != nil {
		t.Fatalf("seed pos %d: %v", mmsi, err)
	}
}

// TestSTSDetection covers: a genuine transfer that then parts (closed with
// ended_at), a pier-side pair inside a port (ignored), and a brief encounter
// under the duration threshold (ignored) — idempotent across two runs.
func TestSTSDetection(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping container-backed STS test in -short mode")
	}
	ctx := context.Background()

	dsn, cleanup, err := testsupport.StartPostgres(ctx)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	t.Cleanup(cleanup)

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	t.Cleanup(pool.Close)

	// 5001/5002: ~110m apart and slow for 40 min, then 5002 drifts off fast.
	// Every vessel below is a seagoing tanker (type 80, 180 m) unless its case
	// says otherwise, so each case isolates one rule.
	if _, err := pool.Exec(ctx, `
INSERT INTO vessels (mmsi, name, ship_type, length_m) VALUES
  (5001,'A',80,180),(5002,'B',80,180),
  (6001,'C',80,180),(6002,'D',80,180),
  (6101,'E',80,180),(6102,'F',80,180),
  (7001,'G',80,180),(7002,'H',80,180),
  (8001,'I',NULL,NULL),(8002,'J',NULL,NULL),
  (8101,'K',70,180),(8102,'L',70,180),
  (8201,'M',80,30),(8202,'N',80,30)`); err != nil {
		t.Fatalf("seed vessels: %v", err)
	}

	seedTrack(ctx, t, pool, 5001, 40, 0, 10.0, 10.0, 1.0)
	seedTrack(ctx, t, pool, 5002, 40, 5, 10.001, 10.0, 0.8)
	seedOne(ctx, t, pool, 5002, 0, 10.5, 10.0, 9.0) // drifted away

	// 6001/6002: close and slow for 40 min but inside the port -> pier-side.
	seedTrack(ctx, t, pool, 6001, 40, 0, 20.0, 20.0, 0.5)
	seedTrack(ctx, t, pool, 6002, 40, 0, 20.001, 20.0, 0.5)

	// 7001/7002: close and slow but only 10 min -> under threshold.
	// Inside the 10 km port clearance but outside the 2 km port polygon: an
	// anchorage, not open sea.
	seedTrack(ctx, t, pool, 6101, 40, 0, 20.05, 20.0, 0.5)
	seedTrack(ctx, t, pool, 6102, 40, 0, 20.051, 20.0, 0.5)

	seedTrack(ctx, t, pool, 7001, 10, 0, 30.0, 30.0, 1.0)
	seedTrack(ctx, t, pool, 7002, 10, 0, 30.001, 30.0, 1.0)

	// Untyped vessels (no static data), two cargo ships with no tanker, and two
	// small tankers: each held together long enough, none is an STS.
	seedTrack(ctx, t, pool, 8001, 40, 0, 40.0, 40.0, 0.5)
	seedTrack(ctx, t, pool, 8002, 40, 0, 40.001, 40.0, 0.5)
	seedTrack(ctx, t, pool, 8101, 40, 0, 41.0, 40.0, 0.5)
	seedTrack(ctx, t, pool, 8102, 40, 0, 41.001, 40.0, 0.5)
	seedTrack(ctx, t, pool, 8201, 40, 0, 42.0, 40.0, 0.5)
	seedTrack(ctx, t, pool, 8202, 40, 0, 42.001, 40.0, 0.5)

	w := NewScanWorker(pool, quietLogger(), defaultLookback)

	// With no port polygons loaded every moored pair would read as a transfer,
	// so the scan must skip rather than record anything.
	if err := w.Work(ctx, &river.Job[ScanArgs]{}); err != nil {
		t.Fatalf("work without ports: %v", err)
	}
	var early int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM sts_events`).Scan(&early); err != nil {
		t.Fatal(err)
	}
	if early != 0 {
		t.Fatalf("sts_events = %d before ports were loaded, want 0", early)
	}

	// A port at (20,20) so the pier-side pair sits inside a polygon.
	if _, err := pool.Exec(ctx, `
INSERT INTO ports (wpi_id, name, country, centroid, polygon)
VALUES ('P','Port','PP', ST_MakePoint(20,20)::geography,
        ST_Buffer(ST_MakePoint(20,20)::geography, 2000)::geography)`); err != nil {
		t.Fatalf("seed port: %v", err)
	}

	if err := w.Work(ctx, &river.Job[ScanArgs]{}); err != nil {
		t.Fatalf("work: %v", err)
	}

	assertState := func(stage string) {
		var count int
		if err := pool.QueryRow(ctx, `SELECT count(*) FROM sts_events`).Scan(&count); err != nil {
			t.Fatal(err)
		}
		if count != 1 {
			t.Fatalf("%s: sts_events count = %d, want 1 (a filtered pair leaked)", stage, count)
		}

		var mmsiA, mmsiB int64
		var open bool
		var minDist float32
		if err := pool.QueryRow(ctx, `
SELECT mmsi_a, mmsi_b, ended_at IS NULL, min_distance FROM sts_events`,
		).Scan(&mmsiA, &mmsiB, &open, &minDist); err != nil {
			t.Fatal(err)
		}
		if mmsiA != 5001 || mmsiB != 5002 {
			t.Errorf("%s: pair = %d/%d, want 5001/5002", stage, mmsiA, mmsiB)
		}
		if open {
			t.Errorf("%s: event still open, want closed (vessels parted)", stage)
		}
		if minDist < 90 || minDist > 200 {
			t.Errorf("%s: min_distance = %.0f m, want ~110", stage, minDist)
		}
	}
	assertState("first run")

	// Rerun reconciles into the same row.
	if err := w.Work(ctx, &river.Job[ScanArgs]{}); err != nil {
		t.Fatalf("work 2: %v", err)
	}
	assertState("second run (idempotent)")
}
