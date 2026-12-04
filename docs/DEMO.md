# Panduan & Naskah Video Demo (≤ 5 Menit) — Kelompok PID-D-4A

**Durasi target:** ±4 menit 30 detik (batas maksimal: 5 menit).  
**Persiapan sebelum rekam:** Pastikan stack sudah menyala (`docker compose ps` hijau), backfill sudah dijalankan, serta tab browser **Airflow (`http://localhost:8080`)** dan **Grafana (`http://localhost:3000`)** sudah terbuka agar tidak menghabiskan waktu tunggu build saat rekaman.

---

## 00:00 – 00:40 | Pembukaan & Cara Running Sistem ke Grafana

**Tampilkan di layar:** Terminal di folder `PID-D-4A/` → jalankan `docker compose ps`.

**Narasi:**
> Halo, kami dari kelompok **PID-D-4A** membawakan proyek **Simulator Telematika Bus Kota (Topik 4A)**. Seluruh pipeline berjalan lokal dengan Docker Compose. Untuk menjalankan sistem inti dari nol hingga siap dibuka di Grafana, jalankan:
> ```bash
> docker compose up --build -d
> ```
> Perintah ini menyalakan seluruh layanan otomatis: **MySQL** (master data, serving, dan data warehouse), **MongoDB** (data mentah dan bersih), **MQTT Mosquitto**, **Bridge**, dan **Apache Kafka** untuk ingest, **Spark Structured Streaming** untuk pemrosesan real-time, **Publisher** yang mensimulasikan **25 bus kota** pada 3 koridor Bandung (1 pesan/detik per bus), serta **Grafana** di port `3000`.

---

## 00:40 – 01:45 | Cara Running Airflow & Fungsinya ke Grafana

**Tampilkan di layar:** Terminal (tunjukkan perintah backfill & Airflow) → pindah ke tab **Airflow (`http://localhost:8080`)**, tunjukkan DAG `bus_kota_seven_day_route_analytics` berstatus hijau (`success`).

**Narasi:**
> Selain jalur streaming real-time, terdapat jalur analitik historis yang diorkestrasi oleh **Apache Airflow**. Pertama, data historis dibangkitkan ke MongoDB:
> ```bash
> BACKFILL_START_AT=2026-12-04T00:00:00Z BACKFILL_DURATION_SECONDS=10800 \
>   docker compose --profile backfill run --rm historical-backfill
> ```
> Lalu Airflow dijalankan dengan:
> ```bash
> docker compose --profile analytics up -d airflow
> ```
> Di `http://localhost:8080`, kita aktifkan dan jalankan DAG **`bus_kota_seven_day_route_analytics`** hingga berstatus **hijau (`success`)**.
>
> **Fungsi Airflow terhadap Grafana:** Airflow mengorkestrasi ETL batch berbasis Pandas yang membaca data telemetri historis mentah dari MongoDB, memvalidasi serta menyaring 3 jenis data kotor (*duplicate*, *out-of-order*, *GPS jump*), menghitung kunjungan halte dan okupansi 15 menit, lalu memuat hasilnya secara idempoten ke **Star Schema MySQL (`fleet_warehouse`)** — yaitu tabel `fact_route_kpi_7d`, `fact_occupancy_15m`, `fact_stop_visit`, `fact_alert`, dan `fact_historical_data_quality_daily`. Tabel-tabel warehouse hasil olahan Airflow inilah yang dibaca langsung oleh panel analitik historis di Grafana.

---

## 01:45 – 02:45 | Akses Grafana & Tampilan Real-Time (Peta Live)

**Tampilkan di layar:** Tab **Grafana (`http://localhost:3000`)** (login `admin` / `local-demo-password`) → dashboard **Bus Kota — Pemantauan Live & KPI**. Tunjukkan peta OpenStreetMap yang refresh setiap 2 detik.

**Narasi:**
> Sekarang kita buka **Grafana** di `http://localhost:3000` pada dashboard yang sudah ter-provision otomatis.
>
> Panel paling atas adalah **Peta Posisi Bus Real-Time** berbasis OpenStreetMap, bersumber dari jalur streaming Spark yang memperbarui tabel `fleet_serving.current_bus_position` di MySQL setiap detik. **25 titik merah** menampilkan posisi terkini `BUS-001` sampai `BUS-025` yang bergerak menyusuri 3 koridor jalan Bandung, sementara **kotak biru** adalah 48 titik halte dari `fleet_master.stop`.
>
> Di bawah peta terdapat dua tabel real-time untuk tantangan signature:
> 1. **Kunjungan Halte Terbaru** (`fact_stop_visit`) yang mencatat kedatangan/keberangkatan pada geofence 50 m beserta status `on_time`, `late`, atau `missed`.
> 2. **Alert Signature Terbaru** (`fact_alert`) yang otomatis terpicu saat bus terlambat > 5 menit (`late_arrival`) atau keluar koridor > 200 m (`off_corridor`).

---

## 02:45 – 04:05 | Output Analitik Historis & Kualitas Data di Grafana

**Tampilkan di layar:** Scroll ke bagian bawah dashboard Grafana (tunjukkan filter `direction` dan 5 panel historis).

**Narasi:**
> Pada bagian bawah dashboard, seluruh panel analitik historis ini bersumber dari **MySQL Data Warehouse (`fleet_warehouse`)** hasil olahan **Airflow DAG**:
> 1. **Tren Ketepatan Waktu — 7 Hari:** persentase ketepatan waktu (*on-time rate*) per koridor.
> 2. **Tren Okupansi — 15 Menit:** rata-rata dan maksimum penumpang per koridor tiap jendela 15 menit.
> 3. **Alert Signature — 7 Hari:** ringkasan jumlah kejadian `late_arrival` dan `off_corridor` per koridor.
> 4. **Kualitas Data — 7 Hari:** perbandingan data kotor yang disisipkan simulator (*injected*) terhadap yang berhasil ditangkap pipeline (*caught*) untuk `duplicate`, `out-of-order`, dan `gps_jump`.
> 5. **Peringkat Koridor dan Arah — 7 Hari:** menampilkan peringkat rute terbaik hingga terburuk berdasarkan *on-time rate*, rata-rata delay, dan jumlah kunjungan `missed`, dilengkapi filter arah `IN`/`OUT` di bagian atas dashboard.

---

## 04:05 – 04:30 | Penutup

**Tampilkan di layar:** Tampilan penuh Grafana atau terminal `docker compose ps`.

**Narasi:**
> Demikian demonstrasi pipeline end-to-end kami — mulai dari simulasi 25 bus, streaming real-time, orkestrasi ETL Airflow ke data warehouse star schema, hingga visualisasi real-time dan historis di Grafana yang berjalan lokal dan reprodusibel. Terima kasih.
