// Package portcall detects port calls: a vessel enters a port polygon, stays
// longer than a minimum duration (filtering out cruise-throughs), then leaves.
// A periodic worker tags recent positions with the port they sit inside,
// run-length-encodes each vessel's stream into contiguous in-port visits (gaps
// and islands), and upserts them into port_calls, opening arrivals and closing
// them on departure.
//
// The scan runs in three steps inside one transaction. Tagging is the expensive
// part, so it happens once, into a temp table, and only for positions that are
// actually inside a port; the visit logic then reads plain rows.
package portcall

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riverqueue/river"

	"github.com/thanderoy/ais-tracker/api/internal/workers/queue"
)

// Defaults tune the detector. lookback bounds how far back each scan reads;
// minDuration is how long a vessel must sit in a port for the stay to count as
// a call rather than a transit. Calls that still overlap the window pin it back
// to their arrival, so lookback only has to cover minDuration plus the scan interval
// with margin.
const (
	defaultLookback    = 2 * time.Hour
	defaultMinDuration = 15 * time.Minute
	defaultInterval    = 5 * time.Minute
)

// tagRecentSQL records every recent position that falls inside a port polygon,
// with the nearest such port when polygons overlap.
//
// The join runs position-first: each position probes the ports' GiST index.
// Left to itself the planner prefers port-first, ANDing each port's spatial
// bitmap with a bitmap of every position in the window, once per port, which
// takes minutes. Work disables bitmap scans for the transaction to rule that
// plan out.
//
// $1 lookback.
const tagRecentSQL = `
CREATE TEMP TABLE pc_tag ON COMMIT DROP AS
SELECT DISTINCT ON (p.mmsi, p.reported_at) p.mmsi, p.reported_at, pt.id AS port_id
FROM positions p
JOIN ports pt ON ST_DWithin(p.geog, pt.polygon, 0)
WHERE p.reported_at > now() - $1::interval
  AND pt.polygon IS NOT NULL
ORDER BY p.mmsi, p.reported_at, ST_Distance(p.geog, pt.centroid)`

// tagPinnedSQL extends the tags back to the arrival of every call that still
// overlaps the window (open, or departed within it), against that call's own
// port. Without it a visit whose arrival has slid out of the window would be
// recomputed from its tail, get a later arrived_at (the upsert key), and be
// recorded a second time.
//
// $1 lookback.
const tagPinnedSQL = `
INSERT INTO pc_tag (mmsi, reported_at, port_id)
SELECT DISTINCT ON (p.mmsi, p.reported_at) p.mmsi, p.reported_at, c.port_id
FROM port_calls c
JOIN ports pt ON pt.id = c.port_id
JOIN positions p ON p.mmsi = c.mmsi
                AND p.reported_at >= c.arrived_at
                AND p.reported_at <= now() - $1::interval
WHERE (c.departed_at IS NULL OR c.departed_at > now() - $1::interval)
  AND ST_DWithin(p.geog, pt.polygon, 0)
ORDER BY p.mmsi, p.reported_at`

const tagIndexSQL = `CREATE INDEX ON pc_tag (mmsi, reported_at)`

// detectSQL collapses each candidate vessel's tagged stream into visits and
// upserts them. Candidates are vessels seen inside a port in the window plus
// vessels with a pinned call; their full position stream is read by
// (mmsi, reported_at) index and tagged by joining pc_tag, with no spatial work.
//
//   - Each candidate's window starts at now() - lookback, or at the arrival of
//     its earliest pinned call if that is earlier.
//   - A visit is open (departed_at NULL) when the vessel's most recent position
//     is still the visit's last position; otherwise it closed on departure.
//   - Visits shorter than minDuration ($2) are dropped, so transits don't count.
//
// $3 is the earliest start of any candidate's window, passed as a constant so
// the planner can exclude older (compressed) chunks; the per-vessel start alone
// is opaque to it and makes every vessel probe every chunk.
//
// $1 lookback, $2 minimum in-port duration, $3 earliest window start.
const detectSQL = `
WITH win AS (
  SELECT mmsi, min(start_at) AS start_at FROM (
    SELECT DISTINCT mmsi, now() - $1::interval AS start_at FROM pc_tag
    UNION ALL
    SELECT mmsi, arrived_at FROM port_calls
    WHERE departed_at IS NULL OR departed_at > now() - $1::interval
  ) s
  GROUP BY mmsi
),
tagged AS (
  SELECT p.mmsi, p.reported_at, p.sog, t.port_id
  FROM win w
  JOIN positions p ON p.mmsi = w.mmsi AND p.reported_at >= w.start_at
                  AND p.reported_at >= $3
  LEFT JOIN pc_tag t ON t.mmsi = p.mmsi AND t.reported_at = p.reported_at
),
grp AS (
  SELECT mmsi, reported_at, sog, port_id,
         row_number() OVER (PARTITION BY mmsi ORDER BY reported_at)
       - row_number() OVER (PARTITION BY mmsi, port_id ORDER BY reported_at) AS island
  FROM tagged
),
visits AS (
  SELECT mmsi, port_id,
         min(reported_at) AS arrived_at,
         max(reported_at) AS last_at,
         min(sog)         AS min_sog,
         count(*)         AS positions
  FROM grp
  WHERE port_id IS NOT NULL
  GROUP BY mmsi, port_id, island
),
latest AS (
  SELECT mmsi, max(reported_at) AS last_seen FROM tagged GROUP BY mmsi
),
final AS (
  SELECT v.mmsi, v.port_id, v.arrived_at,
         CASE WHEN v.last_at < l.last_seen THEN v.last_at END AS departed_at,
         v.min_sog, v.positions
  FROM visits v JOIN latest l ON l.mmsi = v.mmsi
  WHERE v.last_at - v.arrived_at >= $2::interval
)
INSERT INTO port_calls (mmsi, port_id, arrived_at, departed_at, min_sog, positions)
SELECT mmsi, port_id, arrived_at, departed_at, min_sog, positions FROM final
ON CONFLICT (mmsi, port_id, arrived_at) DO UPDATE
  SET departed_at = EXCLUDED.departed_at,
      min_sog     = LEAST(port_calls.min_sog, EXCLUDED.min_sog),
      positions   = EXCLUDED.positions`

// ScanArgs triggers a port-call detection sweep. It carries no data; the
// schedule is owned by the periodic job registered in Register.
type ScanArgs struct{}

// Kind is River's stable identifier for the scan job.
func (ScanArgs) Kind() string { return "portcall_scan" }

// ScanWorker runs the detection query on a schedule.
type ScanWorker struct {
	river.WorkerDefaults[ScanArgs]
	pool        *pgxpool.Pool
	logger      *slog.Logger
	lookback    time.Duration
	minDuration time.Duration
}

// NewScanWorker builds the detector. Non-positive durations fall back to defaults.
func NewScanWorker(pool *pgxpool.Pool, logger *slog.Logger, lookback, minDuration time.Duration) *ScanWorker {
	if logger == nil {
		logger = slog.Default()
	}
	if lookback <= 0 {
		lookback = defaultLookback
	}
	if minDuration <= 0 {
		minDuration = defaultMinDuration
	}
	return &ScanWorker{pool: pool, logger: logger, lookback: lookback, minDuration: minDuration}
}

// Timeout bounds a single scan.
func (w *ScanWorker) Timeout(*river.Job[ScanArgs]) time.Duration { return 2 * time.Minute }

// Work tags in-port positions into a temp table, then runs the visit detection
// over them, all in one transaction (the temp table drops on commit). It logs
// how many port-call rows it wrote or updated.
func (w *ScanWorker) Work(ctx context.Context, _ *river.Job[ScanArgs]) error {
	tx, err := w.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin port-call scan: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	steps := []struct {
		name string
		sql  string
		args []any
	}{
		{"disable bitmap scans", `SET LOCAL enable_bitmapscan = off`, nil},
		{"tag recent positions", tagRecentSQL, []any{w.lookback}},
		{"tag pinned calls", tagPinnedSQL, []any{w.lookback}},
		{"index tags", tagIndexSQL, nil},
		{"analyze tags", `ANALYZE pc_tag`, nil},
	}
	for _, s := range steps {
		if _, err := tx.Exec(ctx, s.sql, s.args...); err != nil {
			return fmt.Errorf("port-call scan: %s: %w", s.name, err)
		}
	}
	var earliest time.Time
	if err := tx.QueryRow(ctx, `
SELECT least(now() - $1::interval, min(arrived_at)) FROM port_calls
WHERE departed_at IS NULL OR departed_at > now() - $1::interval`, w.lookback).Scan(&earliest); err != nil {
		return fmt.Errorf("port-call scan: window start: %w", err)
	}
	tag, err := tx.Exec(ctx, detectSQL, w.lookback, w.minDuration, earliest)
	if err != nil {
		return fmt.Errorf("detect port calls: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit port-call scan: %w", err)
	}
	if n := tag.RowsAffected(); n > 0 {
		w.logger.Info("port-call scan reconciled calls", "rows", n)
	}
	return nil
}

// Register returns a queue.Option that registers the detector and schedules it.
// RunOnStart makes the first scan happen at startup rather than after the first
// full interval. A non-positive interval falls back to the default cadence.
func Register(pool *pgxpool.Pool, logger *slog.Logger, interval, lookback, minDuration time.Duration) queue.Option {
	if interval <= 0 {
		interval = defaultInterval
	}
	return func(r *queue.Registry) {
		river.AddWorker(r.Workers(), NewScanWorker(pool, logger, lookback, minDuration))
		r.AddPeriodic(river.NewPeriodicJob(
			river.PeriodicInterval(interval),
			func() (river.JobArgs, *river.InsertOpts) { return ScanArgs{}, queue.PeriodicOpts(interval) },
			&river.PeriodicJobOpts{RunOnStart: true},
		))
	}
}
