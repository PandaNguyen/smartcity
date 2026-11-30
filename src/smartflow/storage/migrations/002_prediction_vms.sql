-- Phase 3 (SPEC §9.3, ADR-009). Chỉ thêm cột/bảng, không xóa dữ liệu cũ.

ALTER TABLE traffic_agg ADD COLUMN IF NOT EXISTS waiting_time_avg double precision;

-- Dự báo queue_total(t + H) tạo tại cửa sổ 10 s kết thúc ở event_time (prediction-service, upsert).
CREATE TABLE predictions (
  event_time timestamptz NOT NULL, run_id text NOT NULL, intersection_id text NOT NULL,
  horizon_s int NOT NULL, sim_time double precision, target_time timestamptz,
  queue_pred double precision, congestion_level text, model_version text,
  produced_at timestamptz, ingested_at timestamptz,
  PRIMARY KEY (run_id, intersection_id, horizon_s, event_time)
);
SELECT create_hypertable('predictions', 'event_time');
CREATE TRIGGER predictions_ingested BEFORE INSERT OR UPDATE ON predictions
  FOR EACH ROW EXECUTE FUNCTION set_ingested_at();

-- activate / deactivate của từng VMS (§8), ghi bởi sim-runner khi publish.
CREATE TABLE vms_events (
  event_time timestamptz NOT NULL, run_id text NOT NULL, vms_id text NOT NULL, kind text NOT NULL,
  sim_time double precision, edge_id text, trigger_source text, intersections text[],
  rerouted int, declined int, guard_rejected int, unchanged int,
  ingested_at timestamptz,
  PRIMARY KEY (run_id, vms_id, event_time, kind)
);
SELECT create_hypertable('vms_events', 'event_time');
CREATE TRIGGER vms_events_ingested BEFORE INSERT OR UPDATE ON vms_events
  FOR EACH ROW EXECUTE FUNCTION set_ingested_at();
