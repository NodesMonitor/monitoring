DROP INDEX current_observation;
CREATE UNIQUE INDEX current_observation ON observations(node_id,source,target) WHERE current_state;
CREATE INDEX observation_target_history ON observations(node_id,source,target,detected_at DESC,id DESC);
