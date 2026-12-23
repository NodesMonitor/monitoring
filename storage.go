package main

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"math"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/agent/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/001_metrics.sql
var schema string

//go:embed migrations/002_resources.sql
var resourcesSchema string

//go:embed migrations/003_history.sql
var historySchema string

//go:embed migrations/004_buffer_history.sql
var bufferSchema string

//go:embed migrations/005_availability.sql
var availabilitySchema string

//go:embed migrations/006_thresholds.sql
var thresholdSchema string

//go:embed migrations/007_tcp.sql
var tcpSchema string

func migrate(ctx context.Context, db *pgxpool.Pool) error {
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(4102)"); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, "CREATE TABLE IF NOT EXISTS migrations(version int PRIMARY KEY)"); err != nil {
			return err
		}
		for i, sql := range []string{schema, resourcesSchema, historySchema, bufferSchema, availabilitySchema, thresholdSchema, tcpSchema} {
			tag, err := tx.Exec(ctx, "INSERT INTO migrations VALUES($1) ON CONFLICT DO NOTHING", i+1)
			if err != nil {
				return err
			}
			if tag.RowsAffected() > 0 {
				if _, err = tx.Exec(ctx, sql); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

func valid(s *pb.Sample) bool {
	return s.NodeId != "" && len(s.SessionId) > 0 && len(s.SessionId) <= 64 &&
		s.Sequence > 0 && s.Sequence <= math.MaxInt64 && s.MeasuredUnixMs > 0 && s.MeasuredUnixMs < 253402300800000 &&
		len(s.AgentVersion) > 0 && len(s.AgentVersion) <= 64 && len(s.HelperVersion) <= 64 &&
		s.GetCpuPercent() >= 0 && s.GetCpuPercent() <= 100 && s.GetRamTotalBytes() <= math.MaxInt64 &&
		s.GetRamUsedBytes() <= math.MaxInt64 && (s.RamTotalBytes == nil || s.GetRamUsedBytes() <= s.GetRamTotalBytes()) &&
		s.GetUptimeSeconds() <= math.MaxInt64 && validResources(s)
}

func save(ctx context.Context, db *pgxpool.Pool, s *pb.Sample, now time.Time) (bool, error) {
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
			return evaluate(ctx, tx, s, now)
		}
		return err
	})
	return duplicate, err
}

type snapshot struct {
	Status   string          `json:"status"`
	Received *time.Time      `json:"received_at"`
	Sample   json.RawMessage `json:"sample"`
}

func state(received, started, now time.Time) string {
	switch {
	case received.IsZero():
		return "waiting"
	case received.Before(started):
		return "unknown"
	case now.Sub(received) >= 90*time.Second:
		return "offline"
	case now.Sub(received) >= 45*time.Second:
		return "unstable"
	default:
		return "online"
	}
}

func (m *monitor) latest(ctx context.Context, id string) (snapshot, error) {
	var s snapshot
	err := m.db.QueryRow(ctx, "SELECT received_at,sample FROM latest WHERE node_id=$1", id).Scan(&s.Received, &s.Sample)
	if errors.Is(err, pgx.ErrNoRows) {
		return snapshot{Status: "waiting"}, nil
	}
	if err != nil {
		return s, err
	}
	s.Status = m.liveStatus(*s.Received, time.Now())
	return s, nil
}
