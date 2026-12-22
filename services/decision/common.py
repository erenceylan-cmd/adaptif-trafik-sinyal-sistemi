"""Üretici ve sahte veri üreticisinin ortak yardımcıları."""
import json
import os
import time

from confluent_kafka import Producer


def env(name, default=None):
    value = os.environ.get(name, default)
    if value is None:
        raise RuntimeError(f"Ortam değişkeni eksik: {name} (.env dosyasını kontrol edin)")
    return value


def now_ms():
    return int(time.time() * 1000)


def make_producer():
    return Producer({
        "bootstrap.servers": env("KAFKA_BOOTSTRAP"),
        "linger.ms": 20,
        "compression.type": "lz4",
    })


def send(producer, topic, msg, key=None):
    producer.produce(topic, json.dumps(msg).encode("utf-8"),
                     key=(key or msg.get("junction_id", "")).encode("utf-8"))
    producer.poll(0)


def make_run_id(scenario, mode, seed):
    return f"{scenario}_{mode}_seed{seed}_{time.strftime('%Y%m%d-%H%M%S')}"
