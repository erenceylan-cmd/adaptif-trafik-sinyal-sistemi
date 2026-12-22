#!/bin/bash
# ClickHouse şeması. Container ilk kez başlarken otomatik çalışır.
# Her topic için:  Kafka Engine tablosu (kuyruk)  ->  Materialized View  ->  MergeTree tablosu (kalıcı)
# Topic adları ve bağlantı bilgisi .env dosyasından gelir.
set -e

DB="${CLICKHOUSE_DB:-traffic}"
BROKER="${KAFKA_BOOTSTRAP:-kafka:9092}"
KSET="kafka_broker_list = '${BROKER}', kafka_format = 'JSONEachRow', kafka_skip_broken_messages = 100, input_format_skip_unknown_fields = 1"

clickhouse client -n --user "${CLICKHOUSE_USER}" --password "${CLICKHOUSE_PASSWORD}" <<SQL
CREATE DATABASE IF NOT EXISTS ${DB};

-- ===================== sim.runs =====================
CREATE TABLE IF NOT EXISTS ${DB}.runs (
    run_id String, scenario LowCardinality(String), control_mode LowCardinality(String),
    seed UInt32, event LowCardinality(String), ts DateTime64(3)
) ENGINE = MergeTree ORDER BY (run_id, ts);

CREATE TABLE IF NOT EXISTS ${DB}.q_runs (
    run_id String, scenario String, control_mode String, seed UInt32, event String, ts_ms Int64
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_RUNS}', kafka_group_name = 'ch_runs', ${KSET};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_runs TO ${DB}.runs AS
SELECT run_id, scenario, control_mode, seed, event, fromUnixTimestamp64Milli(ts_ms) AS ts FROM ${DB}.q_runs;

-- ===================== traffic.raw =====================
CREATE TABLE IF NOT EXISTS ${DB}.raw (
    run_id String, junction_id LowCardinality(String), lane_id LowCardinality(String),
    approach LowCardinality(String), program_id LowCardinality(String), sim_time Float64, ts DateTime64(3),
    lanes_in_junction UInt16, vehicle_count UInt16, halting_count UInt16,
    waiting_time Float32, mean_speed Float32, occupancy Float32
) ENGINE = MergeTree ORDER BY (run_id, junction_id, ts);

CREATE TABLE IF NOT EXISTS ${DB}.q_raw (
    run_id String, junction_id String, lane_id String, approach String, program_id String, sim_time Float64, ts_ms Int64,
    lanes_in_junction UInt16, vehicle_count UInt16, halting_count UInt16,
    waiting_time Float32, mean_speed Float32, occupancy Float32
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_RAW}', kafka_group_name = 'ch_raw', ${KSET};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_raw TO ${DB}.raw AS
SELECT run_id, junction_id, lane_id, approach, program_id, sim_time, fromUnixTimestamp64Milli(ts_ms) AS ts,
       lanes_in_junction, vehicle_count, halting_count, waiting_time, mean_speed, occupancy
FROM ${DB}.q_raw;

-- ===================== traffic.metrics =====================
CREATE TABLE IF NOT EXISTS ${DB}.metrics (
    run_id String, junction_id LowCardinality(String), program_id LowCardinality(String),
    window_start DateTime64(3), window_end DateTime64(3), steps UInt32, samples UInt32,
    avg_queue Float32, max_queue Float32, queue_main_per_lane Float32, queue_side_per_lane Float32,
    avg_waiting Float32, avg_speed Float32, avg_occupancy Float32,
    last_sim_time Float64, max_src_ts DateTime64(3), emit_ts DateTime64(3)
) ENGINE = ReplacingMergeTree(emit_ts) ORDER BY (run_id, junction_id, window_start);

CREATE TABLE IF NOT EXISTS ${DB}.q_metrics (
    run_id String, junction_id String, program_id String, window_start_ms Int64, window_end_ms Int64,
    steps UInt32, samples UInt32, avg_queue Float32, max_queue Float32,
    queue_main_per_lane Float32, queue_side_per_lane Float32, avg_waiting Float32,
    avg_speed Float32, avg_occupancy Float32, last_sim_time Float64, max_src_ts_ms Int64, emit_ts_ms Int64
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_METRICS}', kafka_group_name = 'ch_metrics', ${KSET};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_metrics TO ${DB}.metrics AS
SELECT run_id, junction_id, program_id,
       fromUnixTimestamp64Milli(window_start_ms) AS window_start, fromUnixTimestamp64Milli(window_end_ms) AS window_end,
       steps, samples, avg_queue, max_queue, queue_main_per_lane, queue_side_per_lane, avg_waiting, avg_speed, avg_occupancy, last_sim_time,
       fromUnixTimestamp64Milli(max_src_ts_ms) AS max_src_ts, fromUnixTimestamp64Milli(emit_ts_ms) AS emit_ts
FROM ${DB}.q_metrics;

-- ===================== signal.decisions =====================
CREATE TABLE IF NOT EXISTS ${DB}.decisions (
    run_id String, junction_id LowCardinality(String), ts DateTime64(3),
    level LowCardinality(String), prev_level LowCardinality(String), action LowCardinality(String),
    from_program LowCardinality(String), to_program LowCardinality(String), reason String,
    consecutive UInt16, src_ts DateTime64(3), window_end DateTime64(3)
) ENGINE = MergeTree ORDER BY (run_id, junction_id, ts);

CREATE TABLE IF NOT EXISTS ${DB}.q_decisions (
    run_id String, junction_id String, decision_ts_ms Int64, level String, prev_level String, action String,
    from_program String, to_program String, reason String, consecutive UInt16,
    src_ts_ms Int64, window_end_ms Int64
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_DECISIONS}', kafka_group_name = 'ch_decisions', ${KSET};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_decisions TO ${DB}.decisions AS
SELECT run_id, junction_id, fromUnixTimestamp64Milli(decision_ts_ms) AS ts, level, prev_level, action,
       from_program, to_program, reason, consecutive,
       fromUnixTimestamp64Milli(src_ts_ms) AS src_ts, fromUnixTimestamp64Milli(window_end_ms) AS window_end
FROM ${DB}.q_decisions;

-- ===================== signal.applied =====================
CREATE TABLE IF NOT EXISTS ${DB}.applied (
    run_id String, junction_id LowCardinality(String), program_id LowCardinality(String), sim_time Float64,
    applied_ts DateTime64(3), decision_ts DateTime64(3), src_ts DateTime64(3),
    e2e_latency_ms Float32, apply_latency_ms Float32
) ENGINE = MergeTree ORDER BY (run_id, junction_id, applied_ts);

CREATE TABLE IF NOT EXISTS ${DB}.q_applied (
    run_id String, junction_id String, program_id String, sim_time Float64,
    applied_ts_ms Int64, decision_ts_ms Int64, src_ts_ms Int64, e2e_latency_ms Float32, apply_latency_ms Float32
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_APPLIED}', kafka_group_name = 'ch_applied', ${KSET};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_applied TO ${DB}.applied AS
SELECT run_id, junction_id, program_id, sim_time,
       fromUnixTimestamp64Milli(applied_ts_ms) AS applied_ts, fromUnixTimestamp64Milli(decision_ts_ms) AS decision_ts,
       fromUnixTimestamp64Milli(src_ts_ms) AS src_ts, e2e_latency_ms, apply_latency_ms
FROM ${DB}.q_applied;

-- ===================== pipeline.stats =====================
CREATE TABLE IF NOT EXISTS ${DB}.pipeline_stats (
    run_id String, component LowCardinality(String), batch_id Int64, ts DateTime64(3),
    input_rows UInt64, input_rows_per_sec Float64, processed_rows_per_sec Float64, batch_duration_ms Float64
) ENGINE = MergeTree ORDER BY (component, ts);

CREATE TABLE IF NOT EXISTS ${DB}.q_pipeline_stats (
    run_id String, component String, batch_id Int64, ts_ms Int64, input_rows UInt64,
    input_rows_per_sec Float64, processed_rows_per_sec Float64, batch_duration_ms Float64
) ENGINE = Kafka SETTINGS kafka_topic_list = '${TOPIC_STATS}', kafka_group_name = 'ch_stats', ${KSET};

CREATE MATERIALIZED VIEW IF NOT EXISTS ${DB}.mv_pipeline_stats TO ${DB}.pipeline_stats AS
SELECT run_id, component, batch_id, fromUnixTimestamp64Milli(ts_ms) AS ts, input_rows,
       input_rows_per_sec, processed_rows_per_sec, batch_duration_ms
FROM ${DB}.q_pipeline_stats;
SQL

echo "ClickHouse şeması hazır: ${DB}"
