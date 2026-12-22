"""
SUMO + TraCI üreticisi (veri kaynağı ve kontrol uygulayıcısı).

Her simülasyon adımında:
  1. Kontrollü kavşaklara giren her şeridin ölçümlerini traffic.raw topic'ine basar.
  2. signal.decisions topic'inden gelen kararları okur; CONTROL_MODE=adaptive ise
     ilgili kavşağın sinyal programını TraCI ile değiştirir ve uçtan uca gecikmeyi
     signal.applied topic'ine yazar.

Kontrol kararı bu serviste VERİLMEZ; sadece karar servisinin kararı uygulanır.
Koşu sonunda SUMO'nun tripinfo / summary çıktıları results/<run_id>/ altına yazılır.
"""
import json
import os
import time

import traci
import yaml
from confluent_kafka import Consumer

from common import env, make_producer, make_run_id, now_ms, send

T_RAW = env("TOPIC_RAW")
T_DECISIONS = env("TOPIC_DECISIONS")
T_APPLIED = env("TOPIC_APPLIED")
T_RUNS = env("TOPIC_RUNS")

CONTROL_MODE = env("CONTROL_MODE", "adaptive")
SCENARIO = env("SCENARIO", "S1")
SEED = int(env("SEED", "1"))
SIM_DURATION = int(env("SIM_DURATION", "1800"))
SIM_SPEED = float(env("SIM_SPEED", "10"))  # gerçek saniye başına simülasyon saniyesi; 0 = beklemesiz
RESULTS_DIR = env("RESULTS_DIR", "/results")


def load_config():
    cfg = yaml.safe_load(open(env("JUNCTIONS_CONFIG"), encoding="utf-8"))
    net = cfg["network"]
    scen_dir = net["scenario_dir"]
    routes = os.path.join(scen_dir, f"{SCENARIO}.rou.xml")
    if not os.path.exists(routes):
        raise SystemExit(f"Senaryo dosyası bulunamadı: {routes}")
    additional = list(net["additional_files"])
    scen_add = os.path.join(scen_dir, f"{SCENARIO}.add.xml")
    if os.path.exists(scen_add):
        additional.append(scen_add)
    return cfg, net["net_file"], routes, additional


def lanes_by_approach(tls_id, corridor_edges):
    """Kavşağa giren şeritler ve her birinin ana yol / yan yol olduğu bilgisi."""
    lanes = []
    for lane in sorted(set(traci.trafficlight.getControlledLanes(tls_id))):
        edge = traci.lane.getEdgeID(lane)
        lanes.append((lane, "main" if edge in corridor_edges else "side"))
    return lanes


def make_consumer(run_id):
    c = Consumer({
        "bootstrap.servers": env("KAFKA_BOOTSTRAP"),
        "group.id": f"producer-{run_id}",
        "auto.offset.reset": "latest",
        "enable.auto.commit": False,
    })
    c.subscribe([T_DECISIONS])
    return c


def wait_for_assignment(consumer, timeout=15):
    """Karar topic'ine abonelik tamamlanmadan simülasyona başlama (ilk kararlar kaçmasın)."""
    end = time.time() + timeout
    while time.time() < end and not consumer.assignment():
        consumer.poll(0.2)


def main():
    cfg, net_file, routes, additional = load_config()
    junctions = cfg["junctions"]
    tls_to_j = {j["tls_id"]: j["id"] for j in junctions}
    programs = cfg["programs"]

    run_id = make_run_id(SCENARIO, CONTROL_MODE, SEED)
    out_dir = os.path.join(RESULTS_DIR, run_id)
    os.makedirs(out_dir, exist_ok=True)

    sumo_cmd = [
        "sumo", "-n", net_file, "-r", routes, "-a", ",".join(additional),
        "--seed", str(SEED), "--begin", "0", "--end", str(SIM_DURATION),
        "--step-length", "1", "--no-step-log", "true", "--no-warnings", "true",
        "--time-to-teleport", "300",
        "--device.emissions.probability", "1",
        "--tripinfo-output", os.path.join(out_dir, "tripinfo.xml"),
        "--summary-output", os.path.join(out_dir, "summary.xml"),
    ]

    producer = make_producer()
    consumer = make_consumer(run_id)
    wait_for_assignment(consumer)

    print(f"Koşu: {run_id} | senaryo={SCENARIO} mod={CONTROL_MODE} tohum={SEED}", flush=True)
    traci.start(sumo_cmd)

    # Ana arter kenarları: config'deki kavşaklara ana yoldan giren kenarlar (sokak adı ortak)
    corridor_name = cfg.get("corridor_name")
    corridor_edges = set()
    for e in traci.edge.getIDList():
        if not e.startswith(":") and corridor_name and traci.edge.getStreetName(e) == corridor_name:
            corridor_edges.add(e)

    lanes = {j["tls_id"]: lanes_by_approach(j["tls_id"], corridor_edges) for j in junctions}
    for tls in tls_to_j:
        traci.trafficlight.setProgram(tls, programs["normal"])
    current = {tls: programs["normal"] for tls in tls_to_j}

    send(producer, T_RUNS, {"run_id": run_id, "scenario": SCENARIO, "control_mode": CONTROL_MODE,
                            "seed": SEED, "event": "start", "ts_ms": now_ms()}, key=run_id)
    json.dump({"run_id": run_id, "scenario": SCENARIO, "control_mode": CONTROL_MODE, "seed": SEED,
               "sim_duration": SIM_DURATION, "sim_speed": SIM_SPEED},
              open(os.path.join(out_dir, "meta.json"), "w"), indent=2)

    applied_count = 0
    raw_count = 0
    t0 = time.time()
    step = 0
    while step < SIM_DURATION:
        traci.simulationStep()
        step += 1
        sim_t = traci.simulation.getTime()
        ts = now_ms()

        # 1) Ölçümleri bas
        for tls, lane_list in lanes.items():
            jid = tls_to_j[tls]
            for lane, approach in lane_list:
                send(producer, T_RAW, {
                    "run_id": run_id, "junction_id": jid, "lane_id": lane, "approach": approach,
                    "program_id": current[tls], "sim_time": sim_t, "ts_ms": ts,
                    "lanes_in_junction": len(lane_list),
                    "vehicle_count": traci.lane.getLastStepVehicleNumber(lane),
                    "halting_count": traci.lane.getLastStepHaltingNumber(lane),
                    "waiting_time": traci.lane.getWaitingTime(lane),
                    "mean_speed": traci.lane.getLastStepMeanSpeed(lane),
                    "occupancy": traci.lane.getLastStepOccupancy(lane) * 100.0,
                })
                raw_count += 1

        # 2) Gelen kararları uygula
        while True:
            msg = consumer.poll(0)
            if msg is None:
                break
            if msg.error():
                continue
            d = json.loads(msg.value())
            if d.get("run_id") != run_id or d.get("action") != "switch":
                continue
            tls = next((t for t, j in tls_to_j.items() if j == d["junction_id"]), None)
            if tls is None or CONTROL_MODE != "adaptive":
                continue
            traci.trafficlight.setProgram(tls, d["to_program"])
            current[tls] = d["to_program"]
            applied = now_ms()
            send(producer, T_APPLIED, {
                "run_id": run_id, "junction_id": d["junction_id"], "program_id": d["to_program"],
                "sim_time": sim_t, "applied_ts_ms": applied, "decision_ts_ms": d["decision_ts_ms"],
                "src_ts_ms": d["src_ts_ms"],
                "e2e_latency_ms": float(applied - d["src_ts_ms"]),
                "apply_latency_ms": float(applied - d["decision_ts_ms"]),
            })
            applied_count += 1
            print(f"  t={sim_t:6.0f}  {d['junction_id']}: {d['from_program']} -> {d['to_program']} "
                  f"({d['reason']}) gecikme={applied - d['src_ts_ms']} ms", flush=True)

        if step % 300 == 0:
            print(f"  t={sim_t:6.0f}  ağdaki araç={traci.vehicle.getIDCount()}  gönderilen kayıt={raw_count}",
                  flush=True)

        # 3) Simülasyon hızını sabitle (SIM_SPEED adım / gerçek saniye)
        if SIM_SPEED > 0:
            lag = t0 + step / SIM_SPEED - time.time()
            if lag > 0:
                time.sleep(lag)

    traci.close()
    send(producer, T_RUNS, {"run_id": run_id, "scenario": SCENARIO, "control_mode": CONTROL_MODE,
                            "seed": SEED, "event": "end", "ts_ms": now_ms()}, key=run_id)
    producer.flush(10)
    consumer.close()
    elapsed = time.time() - t0
    print(f"Koşu bitti: {run_id} | {elapsed:.0f} sn | {raw_count} kayıt "
          f"({raw_count / elapsed:.0f} kayıt/sn) | uygulanan plan değişikliği={applied_count}", flush=True)


if __name__ == "__main__":
    main()
