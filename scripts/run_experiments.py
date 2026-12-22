"""
Deney çalıştırıcı: 3 senaryo x 2 kontrol modu x 3 tohum = 18 koşu.

Her koşu aynı ağ, aynı rota dosyası, aynı süre ve aynı başlangıç koşullarıyla
çalışır; sadece CONTROL_MODE (fixed / adaptive) ve SEED değişir.
Çıktılar: results/<run_id>/ (tripinfo.xml, summary.xml, meta.json) ve results/runs.csv

Kullanım (proje klasöründe):
    python scripts/run_experiments.py
    python scripts/run_experiments.py --scenarios S1 --seeds 1 --speed 20   # hızlı deneme
"""
import argparse
import csv
import os
import re
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def compose(*args, capture=False):
    cmd = ["docker", "compose", *args]
    if capture:
        p = subprocess.run(cmd, cwd=ROOT, text=True, encoding="utf-8", errors="replace",
                           stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        return p.returncode, p.stdout
    return subprocess.run(cmd, cwd=ROOT).returncode, ""


def wait_healthy(service, timeout=240):
    end = time.time() + timeout
    while time.time() < end:
        _, out = compose("ps", "--format", "{{.Service}} {{.Health}}", service, capture=True)
        if "healthy" in out and "unhealthy" not in out:
            return True
        time.sleep(5)
    return False


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--scenarios", default="S1,S2,S3")
    ap.add_argument("--modes", default="fixed,adaptive")
    ap.add_argument("--seeds", default="1,2,3")
    ap.add_argument("--speed", default=None, help="SIM_SPEED (varsayılan .env)")
    args = ap.parse_args()

    print("Altyapı başlatılıyor (Kafka, ClickHouse, Grafana, Spark, karar servisi)...")
    compose("up", "-d", "kafka", "clickhouse", "grafana", "spark", "decision")
    if not wait_healthy("spark"):
        sys.exit("Spark hazır olmadı. 'docker compose logs spark' ile kontrol edin.")
    time.sleep(10)  # akış sorgusunun Kafka'ya bağlanması için

    runs_csv = os.path.join(ROOT, "results", "runs.csv")
    os.makedirs(os.path.dirname(runs_csv), exist_ok=True)
    new_file = not os.path.exists(runs_csv)
    plan = [(s, m, seed) for s in args.scenarios.split(",") for seed in args.seeds.split(",")
            for m in args.modes.split(",")]

    with open(runs_csv, "a", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        if new_file:
            w.writerow(["run_id", "scenario", "control_mode", "seed", "status", "wall_seconds"])
        for i, (scen, mode, seed) in enumerate(plan, 1):
            print(f"\n=== [{i}/{len(plan)}] {scen} | {mode} | tohum {seed} ===", flush=True)
            env_args = ["-e", f"SCENARIO={scen}", "-e", f"CONTROL_MODE={mode}", "-e", f"SEED={seed}"]
            if args.speed:
                env_args += ["-e", f"SIM_SPEED={args.speed}"]
            t0 = time.time()
            code, out = compose("run", "--rm", "--no-deps", *env_args, "producer", capture=True)
            print(out[-1500:], flush=True)
            m = re.search(r"Koşu: (\S+)", out)
            run_id = m.group(1) if m else ""
            w.writerow([run_id, scen, mode, seed, "ok" if code == 0 else f"hata({code})",
                        round(time.time() - t0)])
            f.flush()
            time.sleep(5)  # son pencerelerin işlenmesi için

    print(f"\nBitti. Koşu listesi: {runs_csv}")


if __name__ == "__main__":
    main()
