package control

import (
	"context"
	"errors"

	pb "github.com/NodesMonitor/monitoring/gen/backend/v1"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/protobuf/proto"
)

func load(ctx context.Context, db *pgxpool.Pool) (*pb.ConfigurationReply, error) {
	var data, rev []byte
	err := db.QueryRow(ctx, "SELECT revision,snapshot FROM configuration WHERE singleton").Scan(&rev, &data)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	snap := new(pb.Snapshot)
	if err = proto.Unmarshal(data, snap); err != nil {
		return nil, err
	}
	if err = validate(snap); err != nil {
		return nil, err
	}
	return &pb.ConfigurationReply{Revision: rev, Snapshot: snap}, nil
}

// A revision and its rule timers must always be committed together.
func store(ctx context.Context, db *pgxpool.Pool, reply *pb.ConfigurationReply) error {
	data, err := proto.Marshal(reply.Snapshot)
	if err != nil {
		return err
	}
	return pgx.BeginFunc(ctx, db, func(tx pgx.Tx) error {
		if err := replaceRules(ctx, tx, reply.Snapshot.Rules); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO configuration(revision,snapshot) VALUES ($1,$2)
      ON CONFLICT(singleton) DO UPDATE SET revision=excluded.revision,snapshot=excluded.snapshot`, reply.Revision, data)
		return err
	})
}

func replaceRules(ctx context.Context, tx pgx.Tx, rules []*pb.ThresholdRule) error {
	_, err := tx.Exec(ctx, `CREATE TEMP TABLE incoming_rules (
 node_id uuid, source text, threshold int, hold_minutes int, revision uuid, PRIMARY KEY(node_id,source)
 ) ON COMMIT DROP`)
	if err != nil {
		return err
	}
	if len(rules) > 0 {
		_, err = tx.CopyFrom(ctx, pgx.Identifier{"incoming_rules"}, []string{"node_id", "source", "threshold", "hold_minutes", "revision"}, pgx.CopyFromSlice(len(rules), func(i int) ([]any, error) {
			r := rules[i]
			var node, revision pgtype.UUID
			if err := node.Scan(r.NodeId); err != nil {
				return nil, err
			}
			if err := revision.Scan(r.Revision); err != nil {
				return nil, err
			}
			return []any{node, r.Source, int(r.ThresholdPercent), int(r.HoldMinutes), revision}, nil
		}))
		if err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `WITH retired AS (
 DELETE FROM active_rules a WHERE NOT EXISTS (
 SELECT FROM incoming_rules r WHERE a.node_id=r.node_id AND a.source=r.source AND a.revision=r.revision)
 RETURNING *
 )
 INSERT INTO event_outbox(incident_id,node_id,source,target,action,effective,detected)
 SELECT (item.value->>'incident')::uuid,r.node_id,r.source,item.key,'disabled',now(),now()
 FROM retired r CROSS JOIN LATERAL jsonb_each(r.resources) item
 WHERE item.value->>'incident' IS NOT NULL`)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `INSERT INTO active_rules(node_id,source,threshold,hold_minutes,revision)
 SELECT r.node_id,r.source,r.threshold,r.hold_minutes,r.revision FROM incoming_rules r
 WHERE NOT EXISTS (SELECT FROM active_rules a WHERE a.node_id=r.node_id AND a.source=r.source)`)
	return err
}
