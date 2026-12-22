"""
Eşik tabanlı karar servisi (kontrol katmanı).

traffic.metrics topic'inden gelen pencere göstergelerine göre her kavşak için:
  - yoğunluk seviyesini (low / medium / high) hysteresis ile belirler,
  - yüksek yoğunluk N ardışık pencere sürerse uygun öncelikli planı seçer,
  - yoğunluk M ardışık pencere düşük kalırsa normal plana döner,
  - iki değişiklik arasında minimum kontrol aralığını korur,
ve kararı signal.decisions topic'ine yazar. Analiz (Spark) ve uygulama (producer)
katmanlarından ayrıdır.

Sabit zamanlı (fixed) koşularda karar hesaplanır ama action="observe" olarak
işaretlenir; producer bunları uygulamaz.
"""
import json
from dataclasses import dataclass, field

import yaml
from confluent_kafka import Consumer

from common import env, make_producer, now_ms, send

T_METRICS = env("TOPIC_METRICS")
T_DECISIONS = env("TOPIC_DECISIONS")
T_RUNS = env("TOPIC_RUNS")

LEVELS = ["low", "medium", "high"]
INDICATORS = ["avg_queue", "avg_waiting", "avg_occupancy"]


@dataclass
class JunctionState:
    level: str = "low"
    program: str = "normal"
    high_count: int = 0
    low_count: int = 0
    last_switch_sim: float = -1e9
    history: list = field(default_factory=list)


class DecisionEngine:
    def __init__(self, cfg, programs):
        self.cfg = cfg
        self.programs = programs
        self.state = {}

    def classify(self, m, prev_level):
        """Gösterge değerlerinden seviye; aşağı inişte hysteresis uygulanır."""
        th = self.cfg["thresholds"]
        ratio = self.cfg["hysteresis_ratio"]
        raw = "low"
        for ind in INDICATORS:
            v = m.get(ind) or 0.0
            if v >= th[ind]["high"]:
                raw = "high"
                break
            if v >= th[ind]["medium"]:
                raw = "medium"
        # Hysteresis: önceki seviyeden aşağı inmek için tüm göstergeler eşik*ratio altına düşmeli
        if LEVELS.index(raw) < LEVELS.index(prev_level):
            keep = any((m.get(ind) or 0.0) >= th[ind][prev_level] * ratio for ind in INDICATORS)
            if keep:
                return prev_level
        return raw

    def target_priority(self, m):
        q_main = m.get("queue_main_per_lane") or 0.0
        q_side = m.get("queue_side_per_lane") or 0.0
        if q_side > self.cfg["side_priority_ratio"] * max(q_main, 0.1):
            return self.programs["side_priority"]
        return self.programs["main_priority"]

    def decide(self, m, mode):
        key = (m["run_id"], m["junction_id"])
        st = self.state.setdefault(key, JunctionState(program=self.programs["normal"]))
        prev = st.level
        st.level = self.classify(m, prev)
        st.high_count = st.high_count + 1 if st.level == "high" else 0
        st.low_count = st.low_count + 1 if st.level == "low" else 0

        sim_t = m.get("last_sim_time") or 0.0
        can_switch = sim_t - st.last_switch_sim >= self.cfg["min_switch_interval_s"]
        target, reason = st.program, f"seviye={st.level}"

        if st.high_count >= self.cfg["high_consecutive_windows"]:
            target = self.target_priority(m)
            reason = (f"yüksek yoğunluk {st.high_count} pencere "
                      f"(kuyruk={m.get('avg_queue', 0):.1f}, bekleme={m.get('avg_waiting', 0):.1f} sn, "
                      f"ana/yan={m.get('queue_main_per_lane', 0):.1f}/{m.get('queue_side_per_lane', 0):.1f})")
        elif st.low_count >= self.cfg["low_consecutive_windows"] and st.program != self.programs["normal"]:
            target = self.programs["normal"]
            reason = f"düşük yoğunluk {st.low_count} pencere, normale dönüş"

        action = "hold"
        if target != st.program:
            if not can_switch:
                reason += " | minimum kontrol aralığı dolmadı"
            elif mode == "fixed":
                action = "observe"
            else:
                action = "switch"

        decision = {
            "run_id": m["run_id"], "junction_id": m["junction_id"], "decision_ts_ms": now_ms(),
            "level": st.level, "prev_level": prev, "action": action,
            "from_program": st.program, "to_program": target if action != "hold" else st.program,
            "reason": reason, "consecutive": st.high_count,
            "src_ts_ms": int(m.get("max_src_ts_ms") or 0), "window_end_ms": int(m.get("window_end_ms") or 0),
        }
        if action == "switch":
            st.program = target
            st.last_switch_sim = sim_t
            st.high_count = 0 if target == self.programs["normal"] else st.high_count
        return decision


def main():
    cfg = yaml.safe_load(open(env("CONTROL_CONFIG"), encoding="utf-8"))
    jcfg = yaml.safe_load(open(env("JUNCTIONS_CONFIG"), encoding="utf-8"))
    engine = DecisionEngine(cfg, jcfg["programs"])
    modes = {}

    consumer = Consumer({
        "bootstrap.servers": env("KAFKA_BOOTSTRAP"),
        "group.id": "decision-service",
        "auto.offset.reset": "latest",
    })
    consumer.subscribe([T_METRICS, T_RUNS])
    producer = make_producer()
    print("Karar servisi hazır. Eşikler:", cfg["thresholds"], flush=True)

    while True:
        msg = consumer.poll(1.0)
        if msg is None or msg.error():
            continue
        data = json.loads(msg.value())
        if msg.topic() == T_RUNS:
            modes[data["run_id"]] = data["control_mode"]
            print(f"Koşu {data['event']}: {data['run_id']} ({data['control_mode']})", flush=True)
            continue
        mode = modes.get(data["run_id"], data["run_id"].split("_")[1] if "_" in data["run_id"] else "adaptive")
        d = engine.decide(data, mode)
        send(producer, T_DECISIONS, d)
        producer.poll(0)
        if d["action"] != "hold":
            print(f"[{d['junction_id']}] {d['action']}: {d['from_program']} -> {d['to_program']} | {d['reason']}",
                  flush=True)


if __name__ == "__main__":
    main()
