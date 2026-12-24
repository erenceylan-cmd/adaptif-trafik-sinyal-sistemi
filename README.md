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
cd adaptif-trafik-sinyal-sistemi
cp .env.example .env          # Windows PowerShell: copy .env.example .env
docker compose build          # tek seferlik, ~5-7 GB indirme
```

## Çalıştırma

**Tek komutla tüm sistem** (Kafka, Spark, karar servisi, ClickHouse, Grafana ve bir SUMO koşusu):

```bash
docker compose up -d
docker compose logs -f producer decision     # koşunun ilerleyişi ve plan değişiklikleri
```

Varsayılan koşu `.env` dosyasındaki `SCENARIO`, `CONTROL_MODE` ve `SEED` ile belirlenir.

**Deneyler** (3 senaryo × 2 kontrol modu × 3 tohum = 18 koşu):

```bash
python scripts/run_experiments.py
```

Her koşunun SUMO çıktıları `results/<run_id>/` altına, koşu listesi `results/runs.csv` dosyasına yazılır.

**Sonuç analizi** (tablolar ve grafikler; `pip install matplotlib` gerekir):

```bash
python scripts/analyze_results.py
```

Çıktılar: `results/sonuc_tablosu.csv` (ortalama ± std), `results/iyilesme.csv` (% değişim),
`results/sonuc_ozeti.md` ve `results/grafikler/*.png`. Sistem açıksa kuyruk, uçtan uca gecikme ve
işlenen kayıt/sn ClickHouse'tan da okunur.

**Dashboard:** Grafana'da *Adaptif Trafik → Adaptif Trafik Sinyal Kontrolü*. Üstteki **Koşu** listesinden
koşu seçilir; canlı koşu için varsayılan zaman aralığı son 30 dakikadır, eski koşular için aralığı genişletin.
Paneller: kavşakların anlık durumu ve seçili plan, kuyruk, bekleme, plan değişikliği zaman çizelgesi,
uçtan uca gecikme, Spark işlenen kayıt/sn, hız ve doluluk.

**SUMO olmadan sahte veriyle** (dashboard geliştirmek için):

```bash
docker compose --profile fake up -d --scale producer=0
```

| Arayüz | Adres |
|---|---|
| Grafana | http://localhost:3000 (kullanıcı/şifre `.env` içinde) |
| Spark UI | http://localhost:4040 |
| ClickHouse HTTP | http://localhost:8123 |
| Kafka (dışarıdan) | localhost:29092 |

Teslim için kaynak kod dosyası: `python scripts/bundle_source.py <grupNo>` → `<grupNo>_kaynakkod.txt`

Durdurmak: `docker compose --profile fake down`
Tüm verileri silip sıfırlamak: `docker compose --profile fake down -v`

## Senaryolar

| Senaryo | Açıklama |
|---|---|
| S1 | Normal trafik: ana yolda her yönde 500 araç/saat, yan yollardan 60–100 araç/saat |
| S2 | Ani talep artışı: 600–1200 sn arası doğu yönünde +500 araç/saat |
| S3 | Bozulma: 600–1200 sn arası K2–K3 arasında hız 4 m/s'ye düşer + K3 yan yolundan +200 araç/saat |

Dosyalar: `sumo/scenarios/`. Simülasyon süresi 1800 sn; tohum değiştikçe araç gelişleri rastgele değişir.

## Sonuçlar

3 senaryo × 2 mod × 3 tohum = 18 koşu (1800 sn simülasyon). Adaptifin sabit zamanlıya göre değişimi:

| Senaryo | Bekleme süresi | Seyahat süresi | Duruş sayısı | Throughput | CO₂/araç |
|---|---|---|---|---|---|
| S1 Normal | −20,6% | −7,0% | −13,7% | +0,6% | −5,3% |
| S2 Talep artışı | −28,2% | −11,0% | −19,0% | +8,9% | −8,3% |
| S3 Bozulma | −26,2% | −10,4% | −21,2% | +2,7% | −8,7% |

Ortalama uçtan uca gecikme ~3,4 sn; veri hattı ~90 kayıt/sn (SIM_SPEED=10).

## Eşik mantığı

Karar servisi (`services/decision`) her kavşak ve her pencere için:
1. Kuyruk, bekleme ve doluluk göstergelerinden **düşük / orta / yüksek** seviyeyi belirler (hysteresis ile).
2. Yüksek seviye **2 ardışık pencere** sürerse, yan yol kuyruğu ana yolun 1,5 katını geçiyorsa `side_priority`, aksi halde `main_priority` planını seçer.
3. **3 ardışık düşük** pencereden sonra `normal` plana döner.
4. İki plan değişikliği arasında en az **90 sn** (simülasyon) bekler.

Tüm eşikler `config/control.yaml` dosyasındadır.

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
