package queries

import (
	"context"
	"time"

	"github.com/NodesMonitor/monitoring/internal/availability"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Changes(ctx context.Context, db *pgxpool.Pool, ids []string, window time.Duration, now time.Time) ([]availability.Change, error) {
	from := now.Add(-window)
	rows, err := db.Query(ctx, `WITH selected AS (
 (SELECT DISTINCT ON (node_id,source,target) * FROM observations
 WHERE node_id=ANY($1::uuid[]) AND detected_at<$2 ORDER BY node_id,source,target,detected_at DESC,id DESC)
 UNION ALL SELECT * FROM observations WHERE node_id=ANY($1::uuid[]) AND detected_at BETWEEN $2 AND $3
 )
 SELECT node_id::text,source,target,status,since,coalesce(incident_id::text,'')
 FROM selected ORDER BY detected_at DESC,id DESC`, ids, from, now)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowToStructByPos[availability.Change])
}
