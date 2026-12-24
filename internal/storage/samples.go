package storage

import (
	"context"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"github.com/NodesMonitor/monitoring/internal/thresholds"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func Save(ctx context.Context, db *pgxpool.Pool, s *pb.Sample, now time.Time) (bool, error) {
	duplicate := false
	err := pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, "INSERT INTO receipts(node_id,session_id,sequence) VALUES($1,$2,$3) ON CONFLICT DO NOTHING", s.NodeId, s.SessionId, s.Sequence)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			duplicate = true
			return nil
		}
		_, err = tx.Exec(ctx, `INSERT INTO samples
			(node_id,session_id,sequence,measured_at,received_at,cpu_percent,ram_used_bytes,
			ram_total_bytes,uptime_seconds,agent_version,helper_version,historical,
			swap_used_bytes,swap_total_bytes,load_average,system_info,interfaces,disks,agent_usage)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19)`,
			s.NodeId, s.SessionId, s.Sequence, time.UnixMilli(s.MeasuredUnixMs), now, s.CpuPercent, s.RamUsedBytes,
			s.RamTotalBytes, s.UptimeSeconds, s.AgentVersion, s.HelperVersion, s.Historical,
			s.SwapUsedBytes, s.SwapTotalBytes, s.LoadAverage, s.System, s.Interfaces, s.Disks, s.AgentUsage)
		if err != nil || s.Historical {
			return err
		}
		tag, err = tx.Exec(ctx, `INSERT INTO latest VALUES($1,$2,$3)
    ON CONFLICT(node_id) DO UPDATE SET received_at=excluded.received_at,
    sample=CASE WHEN latest.sample->>'session_id'=excluded.sample->>'session_id' THEN
      jsonb_strip_nulls(jsonb_build_object('system', latest.sample->'system', 'disks', latest.sample->'disks'))
      || excluded.sample ELSE excluded.sample END
    WHERE latest.received_at < excluded.received_at`, s.NodeId, now, s)
		if err == nil && tag.RowsAffected() == 1 {
			return thresholds.Evaluate(ctx, tx, s, now)
		}
		return err
	})
	return duplicate, err
}
