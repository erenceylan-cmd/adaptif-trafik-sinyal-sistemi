"""
Deney sonuçlarının analizi: sabit zamanlı (fixed) ve eşik tabanlı adaptif (adaptive)
kontrolün senaryo bazında karşılaştırılması.

Girdi : results/runs.csv ve her koşu için results/<run_id>/tripinfo.xml
        (+ çalışıyorsa ClickHouse: kuyruk, uçtan uca gecikme, işlenen kayıt/sn)
Çıktı : results/kosu_metrikleri.csv   her koşunun metrikleri
        results/sonuc_tablosu.csv     senaryo x mod: 3 tohumun ortalaması ± std
        results/iyilesme.csv          adaptifin sabit zamanlıya göre % değişimi
        results/sonuc_ozeti.md        rapora yapıştırılabilir tablolar
        results/grafikler/*.png       karşılaştırma grafikleri

Kullanım: python scripts/analyze_results.py      (gereksinim: pip install matplotlib)
"""
import csv
import json
import os
import statistics as st
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RESULTS = os.path.join(ROOT, "results")
CH_URL = os.environ.get("CLICKHOUSE_URL", "http://localhost:8123/")
CH_USER = os.environ.get("CLICKHOUSE_USER", "traffic")
CH_PASS = os.environ.get("CLICKHOUSE_PASSWORD", "traffic123")

SCENARIOS = ["S1", "S2", "S3"]
SCEN_NAMES = {"S1": "S1 Normal", "S2": "S2 Talep artışı", "S3": "S3 Bozulma"}
MODES = ["fixed", "adaptive"]
MODE_NAMES = {"fixed": "Sabit zamanlı", "adaptive": "Eşik tabanlı adaptif"}
COLORS = {"fixed": "#f47230", "adaptive": "#257de0"}

# (anahtar, başlık, birim, düşük daha iyi mi?)
METRICS = [
    ("waiting", "Ortalama bekleme süresi", "sn", True),
    ("travel", "Ortalama seyahat süresi", "sn", True),
    ("time_loss", "Ortalama zaman kaybı", "sn", True),
    ("stops", "Araç başına duruş sayısı", "adet", True),
    ("speed", "Ortalama hız", "m/s", False),
    ("throughput", "Tamamlanan yolculuk (throughput)", "araç", False),
    ("co2", "Araç başına CO₂", "g", True),
    ("queue", "Ortalama kavşak kuyruğu", "araç", True),
    ("latency", "Uçtan uca gecikme (ortalama)", "ms", True),
    ("latency_p95", "Uçtan uca gecikme (p95)", "ms", True),
    ("records_ps", "İşlenen kayıt/sn (Spark)", "kayıt/sn", False),
]


def trip_metrics(path):
    trips = ET.parse(path).getroot().findall("tripinfo")
    if not trips:
        return {}
    dur = [float(t.get("duration")) for t in trips]
    co2 = []
    for t in trips:
        e = t.find("emissions")
        if e is not None:
            co2.append(float(e.get("CO2_abs")) / 1000.0)
    return {
        "waiting": st.mean(float(t.get("waitingTime")) for t in trips),
        "travel": st.mean(dur),
        "time_loss": st.mean(float(t.get("timeLoss")) for t in trips),
        "stops": st.mean(float(t.get("waitingCount")) for t in trips),
        "speed": st.mean(float(t.get("routeLength")) / d for t, d in zip(trips, dur) if d > 0),
        "throughput": float(len(trips)),
        "co2": st.mean(co2) if co2 else None,
    }


def ch_query(sql):
    q = urllib.parse.urlencode({"user": CH_USER, "password": CH_PASS, "query": sql + " FORMAT JSONEachRow"})
    with urllib.request.urlopen(CH_URL + "?" + q, timeout=5) as r:
        return [json.loads(line) for line in r.read().decode().splitlines() if line.strip()]


def ch_metrics(run_id):
    rid = run_id.replace("'", "")
    out = {}
    r = ch_query(f"SELECT avg(avg_queue) AS q FROM traffic.metrics WHERE run_id='{rid}'")
    out["queue"] = r[0]["q"] if r and r[0]["q"] is not None else None
    r = ch_query(f"SELECT count() AS n, avg(e2e_latency_ms) AS a, quantile(0.95)(e2e_latency_ms) AS p "
                 f"FROM traffic.applied WHERE run_id='{rid}'")
    if r and int(r[0]["n"]) > 0:
        out["latency"], out["latency_p95"] = r[0]["a"], r[0]["p"]
    r = ch_query(f"SELECT avg(input_rows_per_sec) AS s FROM traffic.pipeline_stats "
                 f"WHERE run_id='{rid}' AND input_rows > 0")
    out["records_ps"] = r[0]["s"] if r and r[0]["s"] is not None else None
    return out


def fmt(x, nd=1):
    return "—" if x is None else f"{x:.{nd}f}"


def mean_std(vals):
    vals = [v for v in vals if v is not None]
    if not vals:
        return None, None
    return st.mean(vals), (st.stdev(vals) if len(vals) > 1 else 0.0)


def main():
    runs = list(csv.DictReader(open(os.path.join(RESULTS, "runs.csv"), encoding="utf-8")))
    try:
        ch_query("SELECT 1")
        use_ch = True
    except Exception:
        use_ch = False
        print("Uyarı: ClickHouse'a bağlanılamadı (docker compose up -d?). Kuyruk/gecikme/kayıt-sn metrikleri atlanıyor.")

    rows = []
    for r in runs:
        path = os.path.join(RESULTS, r["run_id"], "tripinfo.xml")
        if r["status"] != "ok" or not os.path.exists(path):
            print("Atlandı:", r["run_id"], r["status"])
            continue
        m = {"run_id": r["run_id"], "scenario": r["scenario"], "mode": r["control_mode"], "seed": r["seed"]}
        m.update(trip_metrics(path))
        if use_ch:
            m.update(ch_metrics(r["run_id"]))
        rows.append(m)
        print(f"{r['run_id']}: bekleme={m['waiting']:.1f} sn, seyahat={m['travel']:.1f} sn")

    keys = [k for k, *_ in METRICS]
    with open(os.path.join(RESULTS, "kosu_metrikleri.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["run_id", "senaryo", "mod", "tohum"] + keys)
        for m in rows:
            w.writerow([m["run_id"], m["scenario"], m["mode"], m["seed"]] + [m.get(k) for k in keys])

    # senaryo x mod özetleri
    summary = {}
    for s in SCENARIOS:
        for mode in MODES:
            sel = [m for m in rows if m["scenario"] == s and m["mode"] == mode]
            summary[(s, mode)] = {k: mean_std([m.get(k) for m in sel]) for k in keys}
            summary[(s, mode)]["n"] = len(sel)

    with open(os.path.join(RESULTS, "sonuc_tablosu.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["senaryo", "mod", "koşu"] + [f"{k}_ort" for k in keys] + [f"{k}_std" for k in keys])
        for (s, mode), v in summary.items():
            w.writerow([s, mode, v["n"]] + [v[k][0] for k in keys] + [v[k][1] for k in keys])

    improvement = {}
    with open(os.path.join(RESULTS, "iyilesme.csv"), "w", newline="", encoding="utf-8-sig") as f:
        w = csv.writer(f)
        w.writerow(["senaryo", "metrik", "sabit", "adaptif", "değişim_%", "daha_iyi"])
        for s in SCENARIOS:
            for k, title, unit, lower_better in METRICS:
                a, b = summary[(s, "fixed")][k][0], summary[(s, "adaptive")][k][0]
                if a is None or b is None or a == 0:
                    continue
                ch = 100.0 * (b - a) / a
                better = (ch < 0) == lower_better
                improvement[(s, k)] = ch
                w.writerow([s, k, round(a, 3), round(b, 3), round(ch, 1), "evet" if better else "hayır"])

    # Rapor için markdown özet
    lines = ["# Deney sonuçları (3 tohumun ortalaması ± standart sapma)", ""]
    for s in SCENARIOS:
        lines += [f"## {SCEN_NAMES[s]}", "", "| Metrik | Sabit zamanlı | Eşik tabanlı adaptif | Değişim |",
                  "| --- | --- | --- | --- |"]
        for k, title, unit, _ in METRICS:
            f_, a_ = summary[(s, "fixed")][k], summary[(s, "adaptive")][k]
            if f_[0] is None and a_[0] is None:
                continue
            ch = improvement.get((s, k))
            lines.append(f"| {title} ({unit}) | {fmt(f_[0])} ± {fmt(f_[1])} | {fmt(a_[0])} ± {fmt(a_[1])} | "
                         f"{'—' if ch is None else f'{ch:+.1f}%'} |")
        lines.append("")
    open(os.path.join(RESULTS, "sonuc_ozeti.md"), "w", encoding="utf-8").write("\n".join(lines))

    make_charts(summary)
    print("\nÇıktılar results/ klasöründe: sonuc_tablosu.csv, iyilesme.csv, sonuc_ozeti.md, grafikler/")


def make_charts(summary):
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    out = os.path.join(RESULTS, "grafikler")
    os.makedirs(out, exist_ok=True)
    plt.rcParams.update({"font.size": 10, "axes.spines.top": False, "axes.spines.right": False,
                         "axes.edgecolor": "#9c9c9c", "axes.labelcolor": "#333333",
                         "xtick.color": "#555555", "ytick.color": "#555555"})

    def bar_panel(ax, k, title, unit):
        x = range(len(SCENARIOS))
        width = 0.36
        for i, mode in enumerate(MODES):
            means = [summary[(s, mode)][k][0] or 0 for s in SCENARIOS]
            stds = [summary[(s, mode)][k][1] or 0 for s in SCENARIOS]
            pos = [p + (i - 0.5) * (width + 0.02) for p in x]
            ax.bar(pos, means, width, yerr=stds, capsize=3, color=COLORS[mode], label=MODE_NAMES[mode],
                   error_kw={"elinewidth": 1, "ecolor": "#555555"})
        for j, s in enumerate(SCENARIOS):
            a, b = summary[(s, "fixed")][k][0], summary[(s, "adaptive")][k][0]
            if a and b:
                top = max(a + (summary[(s, "fixed")][k][1] or 0), b + (summary[(s, "adaptive")][k][1] or 0))
                ax.text(j, top * 1.04, f"{100 * (b - a) / a:+.1f}%", ha="center", va="bottom",
                        fontsize=9, color="#333333")
        ax.set_xticks(list(x))
        ax.set_xticklabels([SCEN_NAMES[s] for s in SCENARIOS])
        ax.set_title(f"{title} ({unit})", fontsize=11, loc="left")
        ax.grid(axis="y", color="#e5e5e5", linewidth=0.8)
        ax.set_axisbelow(True)
        ax.margins(y=0.15)

    available = [(k, t, u) for k, t, u, _ in METRICS
                 if any(summary[(s, m)][k][0] is not None for s in SCENARIOS for m in MODES)]
    for k, t, u in available:
        fig, ax = plt.subplots(figsize=(7, 4.2))
        bar_panel(ax, k, t, u)
        ax.legend(frameon=False, loc="upper left")
        fig.tight_layout()
        fig.savefig(os.path.join(out, f"{k}.png"), dpi=150)
        plt.close(fig)

    main_keys = [m for m in available if m[0] in ("waiting", "travel", "stops", "speed", "throughput", "co2")]
    fig, axes = plt.subplots(2, 3, figsize=(15, 8.5))
    for ax, (k, t, u) in zip(axes.flat, main_keys):
        bar_panel(ax, k, t, u)
    for ax in list(axes.flat)[len(main_keys):]:
        ax.axis("off")
    handles, labels = axes.flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 0.955), ncol=2, frameon=False, fontsize=11)
    fig.suptitle("Sabit zamanlı ve eşik tabanlı adaptif kontrol (3 tohum ortalaması, hata çubuğu = std; "
                 "etiket = adaptifin % değişimi)", y=0.99, fontsize=12, color="#333333")
    fig.tight_layout(rect=(0, 0, 1, 0.91))
    fig.savefig(os.path.join(out, "karsilastirma.png"), dpi=150)
    plt.close(fig)


if __name__ == "__main__":
    main()
