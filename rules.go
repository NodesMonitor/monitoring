package main

import (
	"context"
	"log"
	"time"

	"github.com/jackc/pgx/v5"
)

// Each revision starts with an empty timer. Retire active incidents under the
// old configuration in the same transaction that replaces the local snapshot.
func (m *monitor) syncRules(ctx context.Context) error {
	return pgx.BeginTxFunc(ctx, m.db, pgx.TxOptions{IsoLevel: pgx.RepeatableRead}, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `WITH retired AS (
 DELETE FROM active_rules a WHERE NOT EXISTS (
 SELECT FROM backend.enabled_rules() r WHERE a.node_id=r.node_id AND a.source=r.source AND a.revision=r.revision)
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
 SELECT r.node_id,r.source,r.threshold,r.hold_minutes,r.revision FROM backend.enabled_rules() r
 WHERE NOT EXISTS (SELECT FROM active_rules a WHERE a.node_id=r.node_id AND a.source=r.source)`)
		return err
	})
}
func (m *monitor) watchRules(ctx context.Context) {
	for {
		check, cancel := context.WithTimeout(ctx, 4*time.Second)
		err := m.syncRules(check)
		cancel()
		if err != nil {
			log.Print("rule refresh failed, retaining last configuration")
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(5 * time.Second):
		}
	}
}
