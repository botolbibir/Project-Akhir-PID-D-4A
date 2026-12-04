# **PROJECT AKHIR PID 4A (BUS KOTA)**

## **Anggota Kelompok**

| NIM | Nama |
|---|---|
| 245150307111012 | **Made Nugraha Pradnyana** |
| 245150307111049 | **Samuel Putra Halomoan Silitonga** |
| 245150300111037 | **Galang Daffa Ardianto** |

# Pipeline telemetri lokal - tiket 01 sampai 06

Stack lokal mengirim telemetri bus melalui MQTT, bridge MQTT-Kafka, Kafka, dan
Spark Structured Streaming. MongoDB menyimpan semua kedatangan raw dan jalur
telemetri bersih; MySQL menyimpan master data, posisi valid terkini, dimensi warehouse, fakta
kunjungan halte dan alert, agregat okupansi, serta ringkasan kualitas data;
Grafana menampilkan posisi live dan analitik historis tujuh hari.

Simulator membaca master data dari MySQL, menggunakan seed yang dapat diatur,
dan menerbitkan satu pesan gabungan per bus per detik untuk 25 bus pada tiga
koridor simulasi Bandung. Geometri koridor berasal dari snapshot OpenStreetMap
lokal; rute dan halte bukan layanan resmi TMB. Detail cakupan, tanggal, atribusi,
dan lisensi ODbL ada di [`data/OSM-SOURCE.md`](data/OSM-SOURCE.md).

## Menjalankan

Prasyarat: Docker Engine/Desktop dan Docker Compose v2.

```sh
docker compose up --build -d
docker compose ps
```

Compose menjalankan MySQL, MQTT, Kafka, MongoDB, Spark, bridge, simulator, dan
Grafana. Inisialisasi MySQL membuat database `fleet_master`, `fleet_serving`,
dan `fleet_warehouse`. Stream juga memastikan tabel kualitas dan signature tersedia
saat startup agar volume MySQL dari versi sebelumnya tetap dapat dipakai. Service
`master-seed` mengisi tiga koridor, enam arah, 48 titik halte, 25 bus, jadwal
layanan, dan ambang aturan. Spark mulai menyimpan posisi valid terbaru
setiap bus ke `fleet_serving.current_bus_position`.
Simulator menyisipkan GPS jump, pesan out-of-order, dan duplikat secara
deterministik sebesar 0,02% per jenis. Manifest evaluasinya berada di koleksi
MongoDB `injection_manifest`, terpisah dari payload. Spark mempertahankan setiap
delivery raw, mengirim pesan valid dan unik ke `clean_telemetry`, serta
memperbarui `fleet_warehouse.fact_data_quality_daily`. Sampel bersih yang sama
menjadi input detektor signature: geofence halte 50 m membutuhkan dua sampel
berurutan; keterlambatan lebih dari lima menit menghasilkan alert saat
kedatangan, sementara kunjungan yang belum tiba dicatat sementara sebagai
`missed`. Jarak ke polyline koridor memicu alert setelah tiga sampel >200 m dan
memulihkannya setelah tiga sampel ≤150 m. Detektor tidak berjalan untuk bus
parkir atau layover.

Kunjungan disimpan idempoten di `fleet_warehouse.fact_stop_visit`; stream
menulis alert ke `fact_signature_alert`, yang disajikan dengan kontrak
`fact_alert`. State live dan historis disimpan terpisah agar pemrosesan ulang
sejarah tidak memundurkan state bus yang sedang berjalan. Dimensi kendaraan,
koridor/arah, halte, dan tanggal tersedia melalui `dim_vehicle`,
`dim_route_direction`, `dim_stop`, dan `dim_time`.

## Backfill dan analitik tujuh hari

Backfill historis menghasilkan tepat 25 pesan per detik selama tujuh hari
(15.120.000 pesan dasar) dengan waktu virtual dan seed tetap. Data raw ditulis
bertahap ke koleksi MongoDB `historical_raw_telemetry`; pesan tidak diputar ulang
melalui MQTT, Kafka, atau Spark. Penyimpanan memakai ID stabil, sehingga
menjalankan ulang dengan `BACKFILL_START_AT` dan seed yang sama bersifat
idempoten. Ukuran batch default 10.000 pesan, jadi seluruh sejarah tidak
ditampung sekaligus di memori.

Setelah stack utama berjalan, jalankan backfill satu kali:

```sh
docker compose --profile backfill run --rm historical-backfill
```

Waktu mulai default adalah tujuh hari sebelum waktu eksekusi. Untuk mengulang
backfill yang sama, tentukan timestamp UTC yang tetap di `.env`, misalnya
`BACKFILL_START_AT=2026-11-23T00:00:00Z`. Generate 12,1 juta pesan dapat
mengonsumsi waktu dan ruang disk yang cukup besar; jangan gunakan rentang uji
dua menit sebagai pengganti backfill demo penuh.

Airflow berjalan terpisah dari stack live agar beban scheduler tidak mengganggu
demo streaming. Mulai layanan dan dashboardnya:

```sh
docker compose --profile analytics up --build -d airflow
docker compose --profile analytics logs airflow
```

Airflow menyediakan DAG `bus_kota_seven_day_route_analytics` yang berjalan
setiap hari pukul 02.00 UTC. Trigger DAG secara manual dari UI Airflow di
<http://localhost:8080> untuk menjalankan ETL segera. ETL memakai Pandas per
batch, mempertahankan raw dan manifest, menangani duplikat/out-of-order/GPS
jump, lalu mengisi ulang fakta signature, ringkasan kualitas historis,
okupansi 15 menit, dan snapshot KPI tujuh hari di MySQL. Batas KPI memakai
`scheduled_arrival_at` dari tujuh hari terakhir hingga lima menit sebelum
waktu evaluasi; kunjungan `missed` tetap masuk denominator on-time rate.
Peringkat terbaik mengutamakan on-time rate tinggi, delay nonnegatif rata-rata
rendah, lalu `missed` lebih sedikit; peringkat terburuk memakai urutan kebalikan
untuk ketiga metrik tersebut.

Untuk menjalankan ETL satu kali tanpa UI Airflow:

```sh
docker compose --profile etl run --rm historical-etl
```

Seed default simulator adalah `2026`. Untuk mengubah seed atau kredensial lokal,
salin `.env.example` menjadi `.env` lalu sesuaikan nilainya:

```dotenv
SIMULATOR_SEED=2026
MYSQL_ROOT_PASSWORD=local-demo-password
GRAFANA_ADMIN_USER=admin
GRAFANA_ADMIN_PASSWORD=local-demo-password
BACKFILL_START_AT=
BACKFILL_DURATION_SECONDS=604800
BACKFILL_BATCH_SIZE=10000
HISTORICAL_ETL_BATCH_SIZE=10000
```

Nilai password default hanya untuk demo lokal. Jangan gunakan pada sistem
terekspos atau lingkungan produksi. Service live hanya membuka port MQTT,
MongoDB, dan Grafana pada loopback host; MySQL dan Kafka tidak dipublikasikan.
Port Airflow 8080 hanya dipublikasikan ketika profile `analytics` aktif.

## Memverifikasi

Pastikan service berjalan dan simulator menerbitkan batch 25 bus tiap detik:

```sh
docker compose logs --tail=20 master-seed publisher bridge stream
```

Periksa master data di MySQL:

```sh
docker compose exec mysql sh -c \
  'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" fleet_master -e "SELECT route_id, COUNT(*) AS directions FROM route_direction GROUP BY route_id; SELECT COUNT(*) AS stops FROM stop; SELECT COUNT(*) AS vehicles FROM vehicle;"'
```

Peta live Grafana tersedia di <http://localhost:3000>. Login menggunakan
kredensial Grafana di `.env` atau nilai demo default di atas. Dashboard
**Armada Bus Kota — Live** menampilkan seluruh posisi terbaru, termasuk bus
parkir. Setiap marker memiliki `vehicle_id`, koridor, arah, perjalanan, waktu,
kecepatan, okupansi, dan status layanan pada tooltip.

Periksa posisi tersimpan di MySQL:

```sh
docker compose exec mysql sh -c \
  'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" fleet_serving -e "SELECT vehicle_id, route_id, direction_id, latitude, longitude, speed_kmh, service_status FROM current_bus_position ORDER BY vehicle_id;"'
```

Periksa kunjungan halte dan alert signature di warehouse:

```sh
docker compose exec mysql sh -c \
  'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" fleet_warehouse -e "SELECT vehicle_id, stop_id, scheduled_arrival_at, arrival_at, departure_at, status, lateness_seconds FROM fact_stop_visit ORDER BY scheduled_arrival_at DESC LIMIT 20; SELECT alert_type, vehicle_id, status, started_at, resolved_at, details FROM fact_alert ORDER BY started_at DESC LIMIT 20; SELECT route_id, direction_id, scheduled_visits, on_time_rate, average_delay_seconds, missed_visits, best_rank, worst_rank FROM fact_route_kpi_7d ORDER BY as_of DESC, best_rank LIMIT 10;"'
```

Payload raw dan agregat kecepatan 1/15 menit tetap tersedia di MongoDB:

```sh
docker compose exec mongo mongosh bus_fleet --quiet --eval \
  'db.raw_telemetry.findOne({}, {_id: 0})'
docker compose exec mongo mongosh bus_fleet --quiet --eval \
  'db.telemetry_aggregates_1m.find({}, {_id: 0}).sort({window_start: -1}).limit(3).forEach(printjson)'
docker compose exec mongo mongosh bus_fleet --quiet --eval \
  'db.telemetry_aggregates_15m.find({}, {_id: 0}).sort({window_start: -1}).limit(3).forEach(printjson)'
docker compose exec mongo mongosh bus_fleet --quiet --eval \
  'db.injection_manifest.find({}, {_id: 0}).limit(3).forEach(printjson)'
docker compose exec mysql sh -c \
  'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" fleet_warehouse -e "SELECT * FROM fact_data_quality_daily ORDER BY quality_date DESC, anomaly_type;"'
```

`fact_data_quality_daily` dan `fact_historical_data_quality_daily` menyimpan
per tanggal dan jenis anomali jumlah yang disisipkan, tertangkap, terlewat,
serta false positive untuk sumber live dan backfill. Pesan out-of-order
dalam watermark 30 detik masuk jalur bersih berlandaskan event time; pesan yang
lebih lama tetap raw dan terdeteksi, tetapi tidak mengubah posisi atau agregat.
Duplikat tetap raw dan hanya diproses sekali di jalur bersih.

Jadwal layanan memakai `Asia/Jakarta` (05.00-22.00 WIB), dengan headway
terencana 15 menit per arah dan layover terminal 5 menit. Bus yang masih dalam
perjalanan saat layanan tutup menyelesaikan perjalanannya; setelah tiba, bus
tetap mengirim posisi diam di terminal sampai layanan dibuka lagi. Kecepatan
memakai faktor jam sibuk, koridor, dan noise deterministik dari seed.

## Menghentikan

```sh
docker compose down
```

Volume data dan checkpoint tetap ada agar pipeline dapat dilanjutkan. Untuk
menghapus data lokal dan memulai dari awal:

```sh
docker compose down -v
```

Perintah terakhir menghapus data demo lokal.

## Tes logika

Tes kontrak envelope, agregat, master data sintetis, konsistensi seed, injeksi
dan evaluasi kualitas data, generator backfill ber-batch, KPI tujuh hari,
geofence/keterlambatan/missed visit, pemulihan koridor, posisi saat layanan
tutup, dan skenario integrasi Compose:

```sh
python3 -m unittest discover -s tests -v
```

Tes integrasi menjalankan stack terisolasi, memverifikasi master data, raw
MongoDB, posisi MySQL, fakta signature dan ETL historis yang idempoten, serta
dashboard Grafana. Tes tersebut dilewati bila Docker Compose v2 tidak tersedia.

## Deliverable proyek

- Konfigurasi stack: [`docker-compose.yml`](docker-compose.yml) & [`.env.example`](.env.example)
- Laporan akhir: [`laporan.md`](laporan.md)
- Slide presentasi: `slides.pdf` (sumber Markdown di [`docs/SLIDES.md`](docs/SLIDES.md))
- Video demo cadangan (≤ 5 menit): [`video-demo.link`](video-demo.link) (panduan demo di [`docs/DEMO.md`](docs/DEMO.md))
- Refleksi individu (`NIM_Nama.md`): folder [`refleksi/`](refleksi/)
- Sumber dan atribusi OpenStreetMap (ODbL 1.0): [`data/OSM-SOURCE.md`](data/OSM-SOURCE.md)
