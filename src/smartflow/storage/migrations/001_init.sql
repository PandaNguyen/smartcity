-- SPEC §9.3. Sink idempotent: PRIMARY KEY + INSERT ... ON CONFLICT DO UPDATE (Flink JDBC upsert).
-- ingested_at do trigger đặt mỗi lần INSERT/UPDATE: dùng đo latency sink_time − produced_at (§10).

CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE OR REPLACE FUNCTION set_ingested_at() RETURNS trigger AS $$
BEGIN
  NEW.ingested_at := clock_timestamp();
  RETURN NEW;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE runs (
  run_id text PRIMARY KEY, scenario_id text, controller text, seed int,
  mode text, started_at timestamptz, finished_at timestamptz,
  status text, config jsonb
);

CREATE TABLE intersections (
  intersection_id text PRIMARY KEY, tls_id text, name text,
  lon double precision, lat double precision, storage_capacity_veh int
);

CREATE TABLE traffic_obs (
  event_time timestamptz NOT NULL, run_id text NOT NULL, intersection_id text NOT NULL,
  approach text NOT NULL, sim_time double precision, vehicle_count int, queue_veh int,
  halting int, mean_speed double precision, occupancy double precision,
  waiting_time_s double precision, throughput int,
  produced_at timestamptz, ingested_at timestamptz,
  PRIMARY KEY (run_id, intersection_id, approach, event_time)
);
SELECT create_hypertable('traffic_obs', 'event_time');
CREATE TRIGGER traffic_obs_ingested BEFORE INSERT OR UPDATE ON traffic_obs
  FOR EACH ROW EXECUTE FUNCTION set_ingested_at();

CREATE TABLE traffic_agg (
  window_start timestamptz NOT NULL, window_s int NOT NULL, run_id text NOT NULL,
  intersection_id text NOT NULL, vehicle_count_avg double precision,
  queue_avg double precision, queue_max int, speed_avg double precision,
  throughput_sum int, congestion_level text,
  ingested_at timestamptz,
  PRIMARY KEY (run_id, intersection_id, window_s, window_start)
);
SELECT create_hypertable('traffic_agg', 'window_start');
CREATE TRIGGER traffic_agg_ingested BEFORE INSERT OR UPDATE ON traffic_agg
  FOR EACH ROW EXECUTE FUNCTION set_ingested_at();

CREATE TABLE signal_events (
  event_time timestamptz NOT NULL, run_id text NOT NULL, tls_id text NOT NULL, kind text NOT NULL,
  sim_time double precision, from_phase int, to_phase int, reason text,
  ingested_at timestamptz,
  PRIMARY KEY (run_id, tls_id, event_time, kind)
);
SELECT create_hypertable('signal_events', 'event_time');
CREATE TRIGGER signal_events_ingested BEFORE INSERT OR UPDATE ON signal_events
  FOR EACH ROW EXECUTE FUNCTION set_ingested_at();

CREATE TABLE run_metrics (
  run_id text NOT NULL, metric text NOT NULL, value double precision,
  PRIMARY KEY (run_id, metric)
);
-- predictions, vms_events: Phase 3.
