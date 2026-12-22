"""
Sahte veri üreticisi.

SUMO, Spark ve karar servisi olmadan TÜM topic'lere sözleşmeye uygun örnek veri
basar. Grafana dashboard'u ve ClickHouse sorguları bu veriyle bağımsız
geliştirilebilir. Çalıştırma:  docker compose --profile fake up
"""
import math
import random
import time

from common import env, make_producer, make_run_id, now_ms, send

JUNCTIONS = ["K1", "K2", "K3"]
LANES = 4
PROGRAMS = ["normal", "main_priority", "side_priority"]

T_RAW = env("TOPIC_RAW")
T_METRICS = env("TOPIC_METRICS")
T_DECISIONS = env("TOPIC_DECISIONS")
T_APPLIED = env("TOPIC_APPLIED")
T_RUNS = env("TOPIC_RUNS")
T_STATS = env("TOPIC_STATS")
SIM_SPEED = float(env("SIM_SPEED", "10"))
WINDOW_SECONDS = float(env("WINDOW_SECONDS", "5"))


def queue_level(j, t):
    """K2'de simülasyonun ortasında yoğunluk tepe yapar."""
    base = {"K1": 2.0, "K2": 3.0, "K3": 1.5}[j]
    peak = 6.0 if j == "K2" else 1.5
    return max(0.0, base + peak * math.exp(-((t - 900) / 300) ** 2) + random.gauss(0, 0.5))


def main():
    p = make_producer()
    run_no = 0
    while True:
        run_no += 1
        mode = "adaptive" if run_no % 2 else "fixed"
        run_id = make_run_id("FAKE", mode, run_no)
        send(p, T_RUNS, {"run_id": run_id, "scenario": "FAKE", "control_mode": mode,
                         "seed": run_no, "event": "start", "ts_ms": now_ms()}, key=run_id)
        print(f"Sahte koşu başladı: {run_id}", flush=True)

        program = {j: "normal" for j in JUNCTIONS}
        acc = {j: [] for j in JUNCTIONS}
        win_start = now_ms()
        high_count = {j: 0 for j in JUNCTIONS}
        batch = 0

        for sim_t in range(0, 1800):
            ts = now_ms()
            for j in JUNCTIONS:
                for lane in range(LANES):
                    q = queue_level(j, sim_t) * (0.6 if program[j] != "normal" else 1.0)
                    halting = max(0, int(round(q + random.gauss(0, 0.7))))
                    vehicles = halting + random.randint(0, 4)
                    msg = {
                        "run_id": run_id, "junction_id": j, "lane_id": f"{j}_in_{lane}",
                        "approach": "main" if lane < 2 else "side",
                        "program_id": program[j], "sim_time": float(sim_t), "ts_ms": ts,
                        "lanes_in_junction": LANES, "vehicle_count": vehicles,
                        "halting_count": halting, "waiting_time": halting * random.uniform(5, 15),
                        "mean_speed": max(0.0, 13.9 - 1.2 * halting + random.gauss(0, 0.5)),
                        "occupancy": min(100.0, 4.0 * vehicles + random.uniform(0, 3)),
                    }
                    send(p, T_RAW, msg)
                    acc[j].append(msg)

            # Pencere doldu: sahte metrik + karar + uygulama mesajları
            if now_ms() - win_start >= WINDOW_SECONDS * 1000:
                win_end = now_ms()
                batch += 1
                for j in JUNCTIONS:
                    rows = acc[j]
                    steps = max(1, len(rows) // LANES)
                    avg_q = sum(r["halting_count"] for r in rows) / steps
                    metric = {
                        "run_id": run_id, "junction_id": j, "program_id": program[j],
                        "window_start_ms": win_start, "window_end_ms": win_end,
                        "steps": steps, "samples": len(rows), "avg_queue": avg_q,
                        "max_queue": float(max(r["halting_count"] for r in rows)),
                        "queue_main_per_lane": sum(r["halting_count"] for r in rows if r["approach"] == "main") / max(1, sum(1 for r in rows if r["approach"] == "main")),
                        "queue_side_per_lane": sum(r["halting_count"] for r in rows if r["approach"] == "side") / max(1, sum(1 for r in rows if r["approach"] == "side")),
                        "avg_waiting": sum(r["waiting_time"] for r in rows) / max(1, sum(r["vehicle_count"] for r in rows)),
                        "avg_speed": sum(r["mean_speed"] for r in rows) / len(rows),
                        "avg_occupancy": sum(r["occupancy"] for r in rows) / len(rows),
                        "last_sim_time": rows[-1]["sim_time"],
                        "max_src_ts_ms": max(r["ts_ms"] for r in rows), "emit_ts_ms": now_ms(),
                    }
                    send(p, T_METRICS, metric)

                    level = "high" if avg_q > 25 else "medium" if avg_q > 15 else "low"
                    high_count[j] = high_count[j] + 1 if level == "high" else 0
                    target = "main_priority" if high_count[j] >= 2 else ("normal" if level == "low" else program[j])
                    action = "switch" if (mode == "adaptive" and target != program[j]) else "hold"
                    dec_ts = now_ms()
                    send(p, T_DECISIONS, {
                        "run_id": run_id, "junction_id": j, "decision_ts_ms": dec_ts, "level": level,
                        "prev_level": level, "action": action, "from_program": program[j],
                        "to_program": target if action == "switch" else program[j],
                        "reason": f"avg_queue={avg_q:.1f}", "consecutive": high_count[j],
                        "src_ts_ms": metric["max_src_ts_ms"], "window_end_ms": win_end,
                    })
                    if action == "switch":
                        applied = dec_ts + random.randint(20, 120)
                        send(p, T_APPLIED, {
                            "run_id": run_id, "junction_id": j, "program_id": target,
                            "sim_time": float(sim_t), "applied_ts_ms": applied, "decision_ts_ms": dec_ts,
                            "src_ts_ms": metric["max_src_ts_ms"],
                            "e2e_latency_ms": float(applied - metric["max_src_ts_ms"]),
                            "apply_latency_ms": float(applied - dec_ts),
                        })
                        program[j] = target
                    acc[j] = []

                n = steps * LANES * len(JUNCTIONS)
                dur = win_end - win_start
                send(p, T_STATS, {"run_id": run_id, "component": "spark", "batch_id": batch, "ts_ms": win_end,
                                  "input_rows": n, "input_rows_per_sec": n / (dur / 1000),
                                  "processed_rows_per_sec": n / (dur / 1000) * random.uniform(1.5, 3),
                                  "batch_duration_ms": random.uniform(150, 600)}, key="spark")
                win_start = win_end

            p.flush(1)
            time.sleep(1.0 / SIM_SPEED)

        send(p, T_RUNS, {"run_id": run_id, "scenario": "FAKE", "control_mode": mode,
                         "seed": run_no, "event": "end", "ts_ms": now_ms()}, key=run_id)
        p.flush(5)


if __name__ == "__main__":
    main()
