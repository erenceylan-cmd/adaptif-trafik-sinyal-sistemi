# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

SUMO ile simüle edilen gerçek bir kentsel yol ağındaki bağlantılı kavşaklardan gelen veriyi
Kafka üzerinden akıtan, Spark Structured Streaming ile pencere tabanlı analiz eden ve
eşik tabanlı bir karar servisiyle sinyal planlarını otomatik değiştiren servis tabanlı sistem.

## Mimari

| Servis | Görev |
|---|---|
| `producer` | SUMO'yu TraCI ile çalıştırır, şerit verilerini Kafka'ya basar, gelen kararları uygular |
| `kafka` | Gerçek zamanlı veri akışı (tek broker, KRaft) |
| `spark` | Pencere tabanlı gösterge hesabı (kuyruk, bekleme, hız, doluluk) |
| `decision` | Eşik tabanlı karar servisi (analizden ayrı katman) |
| `clickhouse` | Tüm topic'leri Kafka Engine ile saklar |
| `grafana` | Gerçek zamanlı dashboard |

Veri akışı ve mesaj formatları: [`docs/veri_sozlesmesi.md`](docs/veri_sozlesmesi.md)

## Gereksinimler

- Docker Desktop (Windows'ta WSL2 ile) — en az 8 GB RAM, ~20 GB boş disk
- Git

## Kurulum

```bash
git clone <repo-adresi>
cd adaptif-trafik
cp .env.example .env          # Windows PowerShell: copy .env.example .env

# Tüm imajları indir ve derle (tek seferlik, ~5-7 GB indirme)
docker compose --profile sim --profile fake pull --ignore-buildable
docker compose --profile sim --profile fake build
```

## Çalıştırma

```bash
# Altyapı + analiz (Kafka, ClickHouse, Grafana, Spark)
docker compose up -d

# SUMO simülasyonu ile tam sistem
docker compose --profile sim up -d

# SUMO olmadan sahte veriyle (dashboard geliştirmek için)
docker compose --profile fake up -d
```

| Arayüz | Adres |
|---|---|
| Grafana | http://localhost:3000 (kullanıcı/şifre `.env` içinde) |
| Spark UI | http://localhost:4040 |
| ClickHouse HTTP | http://localhost:8123 |
| Kafka (dışarıdan) | localhost:29092 |

Durdurmak: `docker compose --profile sim --profile fake down`
Tüm verileri silip sıfırlamak: `docker compose --profile sim --profile fake down -v`

## Altyapı kontrolü

```bash
docker compose --profile fake up -d
docker compose logs -f spark            # pencere özetleri konsolda akmalı
docker compose exec clickhouse clickhouse-client --user traffic --password traffic123 \
  --query "SELECT junction_id, count() FROM traffic.raw GROUP BY junction_id"
docker compose --profile sim run --rm producer   # SUMO sürümü ve topic listesi yazmalı
```

## Trafik ağı

Konum: **İzmit, Oramiral Salim Dervişoğlu Caddesi**. Arka arkaya üç ışıklı kavşak var
(K1 Kocaelispor girişi, K2 sahil parkı çıkışı, K3 Büyükşehir Belediyesi girişi). K1–K2 arası ~480 m,
K2–K3 arası ~270 m.

Ağ, OpenStreetMap verisinden tek komutla yeniden üretilebilir (SUMO kurulu olmalı):

```bash
python sumo/build_network.py sumo/build_config.yaml
```

Ağı görmek için: `sumo-gui -n sumo/network/network.net.xml -a sumo/network/tls_programs.add.xml`

## Yapılandırma

- `.env` — topic adları, bağlantılar, senaryo, kontrol modu, simülasyon hızı
- `config/junctions.yaml` — kavşaklar ve SUMO trafik ışığı ID'leri
- `config/control.yaml` — eşikler, ardışık pencere sayısı, hysteresis, minimum kontrol aralığı

## Klasör yapısı

```
config/        yapılandırma dosyaları
docs/          veri sözleşmesi ve rapor ekleri
sumo/          SUMO ağı, sinyal programları ve senaryolar
services/      producer, spark, decision servisleri
clickhouse/    veritabanı şeması
grafana/       datasource ve dashboard tanımları
scripts/       deney ve analiz betikleri
results/       deney çıktıları (git'e eklenmez)
```

## Kullanılan harita, veri ve üçüncü taraf yazılımlar

- Harita verisi: © OpenStreetMap katkıcıları (ODbL)
- SUMO (Eclipse SUMO), Apache Kafka, Apache Spark, ClickHouse, Grafana, Docker
- Python kütüphaneleri: `traci`, `eclipse-sumo`, `confluent-kafka`, `PyYAML`, `pyspark`
