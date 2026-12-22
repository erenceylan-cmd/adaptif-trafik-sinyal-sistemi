# Veri Sözleşmesi (Kafka Topic'leri)

Tüm mesajlar **JSON**'dur. Zaman damgaları `*_ms` alanlarında **Unix epoch milisaniye** (duvar saati) cinsindendir.
Topic adları `.env` dosyasından okunur; aşağıdakiler varsayılan adlardır.

## Veri akışı

```
SUMO ⇄ TraCI ── producer ──► traffic.raw ──► Spark ──► traffic.metrics ──► karar servisi ──► signal.decisions ──► producer (setProgram)
                    │                                        │                                       │                     │
                    └─► sim.runs                             └─► pipeline.stats                       │                     └─► signal.applied
                                                                                                    ClickHouse ◄── tüm topic'ler (Kafka Engine) ──► Grafana
```

Kontrol kararı Spark içinde **verilmez**. Spark sadece analiz eder, kararı ayrı servis verir.

## `sim.runs` — koşu başlangıç/bitiş (producer)
| Alan | Tip | Açıklama |
|---|---|---|
| run_id | string | `S2_adaptive_seed1_20261220-141500` |
| scenario | string | S1 / S2 / S3 |
| control_mode | string | fixed / adaptive |
| seed | int | rastgele tohum |
| event | string | start / end |
| ts_ms | long | zaman |

## `traffic.raw` — her simülasyon adımında, her giriş şeridi için 1 mesaj (producer)
| Alan | Tip | Açıklama |
|---|---|---|
| run_id, junction_id, lane_id | string | kavşak (K1..K3) ve SUMO şerit ID'si |
| approach | string | `main` (ana arter) / `side` (yan yol) |
| program_id | string | o anki sinyal planı |
| sim_time | double | simülasyon saniyesi |
| ts_ms | long | mesajın üretildiği an (gecikme ölçümünün başlangıcı) |
| lanes_in_junction | int | kavşaktaki giriş şeridi sayısı |
| vehicle_count | int | şeritteki araç sayısı |
| halting_count | int | duran araç (kuyruk) |
| waiting_time | double | şeritteki araçların toplam bekleme süresi (sn) |
| mean_speed | double | ortalama hız (m/s) |
| occupancy | double | doluluk (%) |

## `traffic.metrics` — pencere başına, kavşak başına 1 mesaj (Spark)
| Alan | Tip | Açıklama |
|---|---|---|
| run_id, junction_id, program_id | string | |
| window_start_ms, window_end_ms | long | pencere sınırları |
| steps, samples | int | penceredeki adım / mesaj sayısı |
| avg_queue | double | kavşağa giren şeritlerdeki toplam duran araç (adım ortalaması) |
| max_queue | double | pencerede tek şeritte görülen en uzun kuyruk |
| queue_main_per_lane, queue_side_per_lane | double | ana arter / yan yol şeritlerinde şerit başına ortalama kuyruk |
| avg_waiting | double | araç başına ortalama bekleme (sn) |
| avg_speed | double | m/s |
| avg_occupancy | double | % |
| last_sim_time | double | penceredeki son simülasyon zamanı |
| max_src_ts_ms | long | penceredeki en yeni `traffic.raw.ts_ms` |
| emit_ts_ms | long | Spark'ın mesajı ürettiği an |

## `signal.decisions` — her metrik penceresi için 1 karar (karar servisi)
| Alan | Tip | Açıklama |
|---|---|---|
| run_id, junction_id | string | |
| decision_ts_ms | long | karar anı |
| level, prev_level | string | low / medium / high |
| action | string | `switch` (plan değişsin) / `hold` (değişiklik yok) / `observe` (sabit zamanlı koşuda, uygulanmaz) |
| from_program, to_program | string | |
| reason | string | kısa açıklama, ör. `avg_queue=27.3>=25 (2 pencere)` |
| consecutive | int | ardışık yüksek pencere sayısı |
| src_ts_ms | long | kararın dayandığı metriğin `max_src_ts_ms` değeri |
| window_end_ms | long | |

## `signal.applied` — plan SUMO'da uygulandığında (producer)
| Alan | Tip | Açıklama |
|---|---|---|
| run_id, junction_id, program_id | string | |
| sim_time | double | uygulandığı simülasyon anı |
| applied_ts_ms, decision_ts_ms, src_ts_ms | long | |
| e2e_latency_ms | double | **uçtan uca gecikme** = applied_ts_ms − src_ts_ms |
| apply_latency_ms | double | applied_ts_ms − decision_ts_ms |

## `pipeline.stats` — işlem hızı (Spark)
| Alan | Tip | Açıklama |
|---|---|---|
| run_id, component | string | component = `spark` |
| batch_id | long | |
| ts_ms | long | |
| input_rows | long | batch'teki kayıt sayısı |
| input_rows_per_sec, processed_rows_per_sec | double | **işlenen kayıt/saniye** |
| batch_duration_ms | double | |

## ClickHouse tabloları
Her topic için bir tablo vardır: `runs`, `raw`, `metrics`, `decisions`, `applied`, `pipeline_stats`
(veritabanı: `traffic`). `*_ms` alanları tabloda `DateTime64(3)` olarak saklanır ve adlarının sonundaki `_ms` kalkar
(ör. `decision_ts_ms` → `ts`, `window_start_ms` → `window_start`). Şema: `clickhouse/init/01_schema.sh`.
