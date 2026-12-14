// Package similar answers "which vessels move like this one" using pgvector
// cosine distance over the latest trajectory embedding per vessel. It is the
// query wrapper behind GET /api/vessels/{mmsi}/similar.
package similar

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// defaultLimit caps results when the caller passes 0.
const defaultLimit = 10

// Result is one similar vessel, scored 0..1 (1 = identical trajectory).
type Result struct {
	MMSI       int64
	Name       string
	Similarity float64
}

// Service runs similarity queries against a pool.
type Service struct {
	pool *pgxpool.Pool
}

// New builds a Service.
func New(pool *pgxpool.Pool) *Service { return &Service{pool: pool} }

// Similar returns the vessels whose latest embedding (for the given method) is
// closest to mmsi's latest embedding, best first. A vessel with no embedding for
// the method yields no results and no error. Comparisons stay within one method;
// mixing embedding spaces is meaningless.
//
// The query is shaped for the HNSW index: the target vector is fetched first and
// passed in as a constant, so ORDER BY embedding <=> $1 is an index scan. Rows
// that are not a vessel's latest window are filtered during that scan, and
// hnsw.iterative_scan keeps the scan going until enough rows survive the filter.
// relaxed_order can return near-ties slightly out of order, so the outer query
// re-sorts by distance.
func (s *Service) Similar(ctx context.Context, mmsi int64, method string, limit int) ([]Result, error) {
	if limit <= 0 {
		limit = defaultLimit
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return nil, fmt.Errorf("similar vessels: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var target string
	err = tx.QueryRow(ctx, `
SELECT embedding::text FROM vessel_embeddings
WHERE mmsi = $1 AND method = $2
ORDER BY window_start DESC LIMIT 1`, mmsi, method).Scan(&target)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("similar vessels: target: %w", err)
	}

	if _, err := tx.Exec(ctx, `SET LOCAL hnsw.iterative_scan = relaxed_order`); err != nil {
		return nil, fmt.Errorf("similar vessels: iterative scan: %w", err)
	}

	const q = `
SELECT n.mmsi, coalesce(v.name, ''), 1 - n.dist AS similarity
FROM (
  SELECT e.mmsi, e.embedding <=> $1::vector AS dist
  FROM vessel_embeddings e
  WHERE e.method = $2 AND e.mmsi <> $3
    AND NOT EXISTS (
      SELECT 1 FROM vessel_embeddings newer
      WHERE newer.mmsi = e.mmsi AND newer.method = e.method
        AND newer.window_start > e.window_start
    )
  ORDER BY e.embedding <=> $1::vector
  LIMIT $4
) n
LEFT JOIN vessels v ON v.mmsi = n.mmsi
ORDER BY n.dist`
	rows, err := tx.Query(ctx, q, target, method, mmsi, limit)
	if err != nil {
		return nil, fmt.Errorf("similar vessels: %w", err)
	}
	defer rows.Close()

	var out []Result
	for rows.Next() {
		var r Result
		if err := rows.Scan(&r.MMSI, &r.Name, &r.Similarity); err != nil {
			return nil, fmt.Errorf("scan result: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
