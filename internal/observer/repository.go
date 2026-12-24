package observer

import (
	"context"
	"time"

	pb "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/NodesMonitor/monitoring/internal/probes"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Save writes every transition and outbox event in the caller's transaction.
func (b *Batch) Save(ctx context.Context, tx pgx.Tx) error {
	for _, c := range b.changes {
		k, o := c.key, c.observation
		// Retire disabled markers too if the same target is enabled again.
		if _, err := tx.Exec(ctx, `UPDATE observations SET current_state=false WHERE node_id=$1 AND source=$2 AND target=$3 AND current_state`, k.Node, k.Source, k.Target); err != nil {
			return err
		}
		if c.action != "" {
			if _, err := tx.Exec(ctx, `INSERT INTO event_outbox(incident_id,node_id,source,target,action,effective,detected)
 VALUES($1,$2,$3,$4,$5,$6,$7)`, c.eventID, k.Node, k.Source, k.Target, c.action, o.Since, c.detected); err != nil {
				return err
			}
		}
		if _, err := tx.Exec(ctx, `INSERT INTO observations(node_id,source,target,status,since,detected_at,incident_id)
 VALUES($1,$2,$3,$4,$5,$6,NULLIF($7,'')::uuid)`, k.Node, k.Source, k.Target, o.Status, o.Since, c.detected, o.Incident); err != nil {
			return err
		}
	}
	b.changes = nil
	return nil
}

func load(ctx context.Context, tx pgx.Tx) (States, error) {
	rows, err := tx.Query(ctx, `SELECT node_id::text,source,target,status,since,coalesce(incident_id::text,'')
 FROM observations WHERE current_state AND status<>'disabled'`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := States{}
	for rows.Next() {
		var k Key
		var o Observation
		if err := rows.Scan(&k.Node, &k.Source, &k.Target, &o.Status, &o.Since, &o.Incident); err != nil {
			return nil, err
		}
		states[k] = o
	}
	return states, rows.Err()
}

func targets(ctx context.Context, db *pgxpool.Pool, snapshot *pb.Snapshot, trustPeer bool) ([]Target, error) {
	ids := make([]string, len(snapshot.Nodes))
	for i, n := range snapshot.Nodes {
		ids[i] = n.NodeId
	}
	rows, err := db.Query(ctx, "SELECT node_id::text,received_at FROM latest WHERE node_id=ANY($1::uuid[])", ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	seen := make(map[string]*time.Time, len(ids))
	for rows.Next() {
		var id string
		var at time.Time
		if err := rows.Scan(&id, &at); err != nil {
			return nil, err
		}
		seen[id] = &at
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	nodes := make([]Target, len(ids))
	for i, n := range snapshot.Nodes {
		t := probes.Target{ID: n.NodeId, Interval: int(n.IntervalSeconds), Timeout: int(n.TimeoutSeconds), Failures: int(n.Failures)}
		if trustPeer {
			t.Peer = n.Peer
		}
		if len(n.TcpEndpoints) > 0 {
			t.TCP = n.TcpEndpoints[0]
			t.Extra = n.TcpEndpoints[1:]
		}
		nodes[i] = Target{Target: t, Received: seen[n.NodeId]}
		if n.EnrolledUnixUs != nil {
			at := time.UnixMicro(n.GetEnrolledUnixUs())
			nodes[i].Enrolled = &at
		}
	}
	return nodes, nil
}
