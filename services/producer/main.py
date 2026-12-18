"""
SUMO + TraCI üreticisi.

1. AŞAMA (şu an): Sadece SUMO kurulumunu ve Kafka bağlantısını doğrular.
3. AŞAMA: SUMO'yu TraCI ile adım adım çalıştırıp şerit verilerini traffic.raw
topic'ine basacak, signal.decisions topic'inden gelen planları uygulayacak.
"""
import subprocess

from common import env, make_producer


def main():
    version = subprocess.run(["sumo", "--version"], capture_output=True, text=True).stdout.splitlines()[0]
    print("SUMO:", version, flush=True)

    p = make_producer()
    meta = p.list_topics(timeout=10)
    print("Kafka topic'leri:", sorted(t for t in meta.topics if not t.startswith("__")), flush=True)
    print("CONTROL_MODE =", env("CONTROL_MODE"), "| SCENARIO =", env("SCENARIO"), flush=True)
    print("1. aşama kontrolü başarılı. Simülasyon döngüsü 3. aşamada eklenecek.", flush=True)


if __name__ == "__main__":
    main()
