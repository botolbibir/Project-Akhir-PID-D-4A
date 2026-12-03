# Laporan Proyek Akhir — Simulator Telematika Bus Kota (Topik 4A)

**Mata Kuliah:** Pemrosesan dan Infrastruktur Data  
**Kelompok:** PID-D-4A  
**Program Studi:** Teknik Komputer, Fakultas Ilmu Komputer, Universitas Brawijaya  
**Tahun:** 2026

---

## 1. Gambaran Umum Proyek

### 1.1 Tujuan

Proyek ini membangun *pipeline* pengolahan dan integrasi data dari awal sampai akhir (end-to-end) untuk memantau 25 bus kota simulasi di tiga koridor wilayah Bandung. Semuanya berjalan di komputer lokal dengan Docker Compose, tanpa perangkat keras fisik dan tanpa layanan cloud berbayar.

### 1.2 Cakupan Sistem

Sistem ini mencakup hal-hal berikut:

- Pembangkitan data telemetri GPS dan jumlah penumpang secara deterministik (memakai seed tetap, sehingga hasilnya bisa diulang).
- Aliran data secara real-time.
- Penyimpanan data mentah.
- Pembersihan data dan evaluasi kualitas data.
- Deteksi event operasional (*signature*), seperti keterlambatan bus.
- Pemrosesan batch data historis ke data warehouse berbentuk *star schema*.
- Visualisasi peta live dan analitik kinerja rute di Grafana.

### 1.3 Jaringan Simulasi

Jaringan terdiri atas tiga koridor generik: `R01`, `R02`, dan `R03`. Tiap koridor punya dua arah perjalanan (`OUT` dan `IN`) dan delapan halte, termasuk terminal awal dan akhir. Total ada 48 titik halte.

| Koridor | Panjang Lintasan Satu Arah | Jumlah Bus |
|---|---:|---:|
| `R01` | 3.414,6 m | 9 |
| `R02` | 4.390,7 m | 8 |
| `R03` | 4.829,0 m | 8 |
| **Total** | | **25** |

Jumlah 25 bus ini melebihi syarat minimum 20 kendaraan. Setiap bus ditugaskan tetap pada satu koridor.

### 1.4 Parameter Layanan

- **Frekuensi pesan:** setiap bus mengirim satu pesan gabungan per detik (1 Hz), termasuk saat berhenti atau parkir di terminal.
- **Zona waktu dan jam operasi:** `Asia/Jakarta` (WIB), pukul 05.00–22.00 setiap hari.
- **Headway terencana:** 15 menit.
- **Kecepatan rencana:** 20 km/jam.
- **Waktu berhenti (dwell) rencana:** 30 detik per halte.
- **Layover terminal:** 5 menit sebelum bus berbalik arah.

### 1.5 Sumber Data Peta dan Lisensi

Geometri jalan koridor diambil dari snapshot statis OpenStreetMap (OSM) lokal. Data diekstrak lewat Overpass API pada `2026-11-27T06:39:52Z` dengan bounding box `-6.96, 107.57, -6.87, 107.67`, mencakup jalan primer, sekunder, tersier, dan *unclassified*. Hasilnya disimpan di [`data/bandung_osm_routes.geojson`](data/bandung_osm_routes.geojson).

Data turunan ini memuat atribusi `© OpenStreetMap contributors` dan mengikuti lisensi Open Database License (ODbL) 1.0, sebagaimana tercatat di [`data/OSM-SOURCE.md`](data/OSM-SOURCE.md).

**Catatan penting:** koridor, halte, dan jadwal bersifat sintetis untuk keperluan simulasi. Semuanya tidak diklaim sebagai rute resmi Trans Metro Bandung (TMB).

---

## 2. Arsitektur Sistem

### 2.1 Prinsip Rancangan

Sistem memisahkan dua jalur pemrosesan:

- **Jalur streaming (live)** untuk pemantauan langsung.
- **Jalur batch (historis)** untuk analitik beberapa hari.

Pemisahan ini membuat pemrosesan ulang data lama tidak membebani broker live dan tidak memundurkan state bus yang sedang beroperasi. Kedua jalur tetap memakai master data yang sama di `fleet_master`, serta aturan domain dan kontrak tabel yang sama di `fleet_warehouse`.

### 2.2 Diagram Arsitektur

```mermaid
flowchart LR
    OSM["Snapshot OSM Bandung<br/>(ODbL 1.0)"] --> SEED["master-seed (Python)"]
    SEED --> MASTER["MySQL: fleet_master<br/>(koridor, halte, bus, jadwal, aturan)"]

    PUB["Simulator Live<br/>25 bus x 1 Hz"] --> MQTT["Eclipse Mosquitto<br/>(MQTT)"]
    MQTT --> BRIDGE["MQTT-Kafka Bridge<br/>(Python)"]
    BRIDGE --> KAFKA["Apache Kafka<br/>topic: bus-telemetry"]
    KAFKA --> SPARK["Spark Structured Streaming<br/>(validasi, window, signature)"]
    MASTER --> SPARK

    SPARK --> MONGO["MongoDB: bus_fleet<br/>(raw_telemetry, clean_telemetry,<br/>agregat 1m/15m, manifest)"]
    SPARK --> SERVING["MySQL: fleet_serving<br/>(current_bus_position)"]
    SPARK --> WH["MySQL: fleet_warehouse<br/>(star schema fakta & dimensi)"]

    BACKFILL["Historical Backfill<br/>(virtual-time batch)"] --> MONGO
    MONGO --> ETL["Airflow / Pandas ETL<br/>(historical_etl)"]
    MASTER --> ETL
    ETL --> WH

    SERVING --> GRAFANA["Grafana 11.4<br/>(Geomap Live OSM + KPI Historis)"]
    WH --> GRAFANA
    MASTER --> GRAFANA
```

### 2.3 Alur Data Jalur Live

1. **Persiapan master data.** Snapshot OSM Bandung (ODbL 1.0) diproses oleh `master-seed` (Python) dan disimpan di MySQL `fleet_master` (koridor, halte, bus, jadwal, aturan).
2. **Publikasi telemetri.** Service `publisher` membaca master data dari MySQL, lalu mengirim pesan telemetri 25 bus setiap detik ke broker MQTT (`eclipse-mosquitto:2.0.20`).
3. **Penerusan ke Kafka.** Service `bridge` (Python) meneruskan pesan dari MQTT ke topik Kafka `bus-telemetry` (`confluentinc/cp-kafka:7.7.1`, 3 partisi).
4. **Pemrosesan stream.** Service `stream` menjalankan Apache Spark 3.5.6 Structured Streaming, yang melakukan validasi, windowing, dan deteksi signature. Spark juga membaca master data dari `fleet_master`.
5. **Penyimpanan hasil.** Spark menulis keluaran ke tiga tempat (lihat tabel di bawah).
6. **Visualisasi.** Grafana 11.4 membaca `fleet_serving`, `fleet_warehouse`, dan `fleet_master` untuk menampilkan peta live (Geomap OSM) dan KPI historis.

| Tujuan Penyimpanan | Isi |
|---|---|
| MongoDB `bus_fleet` | `raw_telemetry` (seluruh pesan asli tanpa diubah), `clean_telemetry` (data yang sudah disaring), agregat kecepatan 1 menit dan 15 menit, serta koleksi manifest |
| MySQL `fleet_serving` | `current_bus_position` (posisi valid terbaru tiap bus) |
| MySQL `fleet_warehouse` | Fakta kunjungan halte, alert signature, dan ringkasan kualitas data harian |

### 2.4 Alur Data Jalur Historis

1. `historical-backfill` membangkitkan data batch dengan waktu virtual dan menyimpannya langsung ke koleksi `historical_raw_telemetry` di MongoDB.
2. `historical-etl` (yang juga dijadwalkan harian lewat DAG Airflow `bus_kota_seven_day_route_analytics`) memproses data tersebut dengan Pandas, dengan bantuan master data dari `fleet_master`.
3. Hasilnya mengisi ulang fakta warehouse, agregat okupansi 15 menit, dan snapshot KPI rute di `fact_route_kpi_7d`.

---

## 3. Skema Pesan Telemetri

Setiap bus diwakili satu perangkat logis bertipe `bus_telematics`. Perangkat ini menggabungkan pembacaan GPS dan penghitung penumpang dalam satu pesan JSON.

### 3.1 Aturan Penting

- **Format waktu:** timestamp peristiwa selalu disimpan dalam UTC ISO-8601 (berakhiran `Z`), lalu dikonversi ke WIB saat dibandingkan dengan jadwal layanan.
- **Identitas pesan:** `message_id` dibentuk secara deterministik dari pasangan `device_id` dan timestamp. Dengan begitu pesan duplikat bisa dikenali secara pasti, tanpa menghilangkan salinan mentahnya di MongoDB.

### 3.2 Contoh Pesan

```json
{
  "message_id": "TEL-001:2026-12-03T08:13:04Z",
  "device_id": "TEL-001",
  "device_type": "bus_telematics",
  "vehicle_id": "BUS-001",
  "route_id": "R01",
  "direction_id": "OUT",
  "trip_id": "R01-OUT-BUS-001-20261203T074500Z",
  "timestamp": "2026-12-03T08:13:04Z",
  "service_status": "in_service",
  "data": {
    "lat": -6.89444,
    "lon": 107.61297,
    "speed_kmh": 16.23,
    "heading": 2.1,
    "passengers_in": 0,
    "passengers_out": 0,
    "occupancy": 18
  }
}
```

### 3.3 Batas Nilai Data

| Field | Rentang yang Diizinkan |
|---|---|
| Kecepatan (`speed_kmh`) | 0–60 km/jam |
| Arah (`heading`) | 0 hingga kurang dari 360 derajat |
| Okupansi (`occupancy`) | 0–80 orang |

Nilai `passengers_in` dan `passengers_out` hanya dikirim satu kali per kunjungan halte. Tujuannya agar proses deduplikasi dan pemrosesan ulang tidak menghitung penumpang dua kali.

---

## 4. Desain Basis Data dan Star Schema Warehouse

### 4.1 Pembagian Database MySQL

MySQL 8.4 dibagi menjadi tiga skema sesuai perannya. Skema ini dibuat lewat [`mysql/init/01-schemas.sql`](mysql/init/01-schemas.sql).

| Database | Peran | Isi |
|---|---|---|
| `fleet_master` | Acuan operasional tunggal | Tabel `corridor`, `route_direction`, `stop`, `vehicle`, `service_schedule`, `rule_threshold` |
| `fleet_serving` | Melayani peta live | Hanya tabel `current_bus_position` (kunci primer `vehicle_id`), sehingga Grafana cukup membaca 25 baris terbaru tanpa memindai riwayat GPS mentah |
| `fleet_warehouse` | Analitik dan audit kualitas data | Star schema dengan 4 tabel dimensi dan 6 tabel/view fakta |

### 4.2 Tabel Dimensi di `fleet_warehouse`

| Tabel | Fungsi |
|---|---|
| `dim_vehicle` | Identitas bus: `vehicle_id`, `device_id`, koridor penugasan, kapasitas |
| `dim_route_direction` | Kombinasi koridor dan arah: `route_id`, `direction_id`, panjang koridor, faktor kecepatan |
| `dim_stop` | Titik halte: `stop_id`, urutan, koordinat, jarak kumulatif, penanda terminal |
| `dim_time` | Kalender harian: tanggal, tahun, kuartal, bulan, minggu ISO, nama hari |

### 4.3 Tabel Fakta di `fleet_warehouse`

| Tabel / View | Grain dan Fungsi Utama |
|---|---|
| `fact_stop_visit` | 1 baris per kunjungan bus ke halte dalam 1 perjalanan (`visit_id` idempoten). Memuat jadwal, kedatangan, keberangkatan, `lateness_seconds`, dan status akhir (`on_time`, `late`, `missed`) |
| `fact_alert` (view atas `fact_signature_alert`) | 1 baris per episode alert (`late_arrival` atau `off_corridor`), dengan ID idempoten agar eksekusi ulang ETL tidak menggandakan alert |
| `fact_data_quality_daily` dan `fact_historical_data_quality_daily` | Ringkasan harian per jenis anomali (`injected_count`, `caught_count`, `missed_count`, `false_positive_count`) untuk jalur live dan historis |
| `fact_occupancy_15m` | Rata-rata dan maksimum okupansi per koridor, arah, dan jendela 15 menit |
| `fact_route_kpi_7d` | Snapshot peringkat dan KPI rute: `scheduled_visits`, `on_time_rate`, `average_delay_seconds`, `missed_visits`, `best_rank`, `worst_rank` |

---

## 5. Evaluasi Kualitas Data (Injected vs Caught)

### 5.1 Anomali yang Disisipkan

Simulator menyisipkan tiga jenis anomali secara deterministik, dengan laju 0,02% per jenis. Label kebenarannya dicatat di koleksi manifest terpisah dan tidak dimasukkan ke payload pesan. Koleksi manifest yang dipakai adalah `injection_manifest` (live) dan `historical_injection_manifest` (backfill).

| Anomali | Cara Disisipkan | Cara Penanganan / Deteksi |
|---|---|---|
| `gps_jump` | Koordinat dipindahkan sejauh 300–500 m dalam 1 detik | Dideteksi dari kecepatan implisit di atas 80 km/jam. Posisi valid terakhir tidak diubah |
| `out_of_order` | Pengiriman pesan ditahan 1–15 detik, dengan timestamp asli tetap | Diurutkan berdasarkan event time dalam watermark 30 detik |
| `duplicate` | Dikirim salinan identik dengan `message_id` yang sama | Tetap disimpan di raw, tetapi hanya diproses sekali di jalur bersih |

### 5.2 Hasil Pengujian Jalur Live

Pengujian live mengumpulkan **70.551** pesan raw di MongoDB, terdiri atas **69.850** pesan bersih dan **34** entri manifest. Ringkasan hariannya ada di `fleet_warehouse.fact_data_quality_daily`:

| Tanggal | Jenis Anomali | Disisipkan | Tertangkap | Terlewat | False Positive |
|---|---|---:|---:|---:|---:|
| 2026-12-03 | `duplicate` | 11 | 11 | 0 | 0 |
| 2026-12-03 | `out_of_order` | 10 | 9 | 1 | 0 |
| 2026-12-03 | `gps_jump` | 13 | 13 | 0 | 677 |

Hasil utamanya:

- **Recall 100%** untuk `duplicate` (11/11) dan `gps_jump` (13/13).
- **Recall 90%** untuk `out_of_order` (9/10).
- Tidak ada false positive pada `duplicate` dan `out_of_order`.

**Penjelasan 677 false positive pada `gps_jump`.** Angka ini bukan akibat kegagalan ambang 80 km/jam pada kondisi normal. Penyebabnya adalah logika jadwal simulator yang diperbarui di tengah sesi live, sebelum tabel `current_bus_position` di-reset. Posisi awal bus yang meloncat antar-segmen koridor lalu terbaca dengan benar sebagai kecepatan implisit di atas 80 km/jam terhadap state lama, sampai state akhirnya disinkronkan ulang.

### 5.3 Hasil Pengujian Jalur Historis

Pengujian backfill berwaktu virtual berlangsung 3 jam, dari `2026-12-02T23:30:00Z` sampai `2026-12-03T02:30:00Z` (setara 06.30–09.30 WIB). Periode ini mencakup waktu sebelum dan selama jam sibuk pagi.

| Ukuran | Jumlah |
|---|---:|
| Pesan raw di MongoDB | 216.043 |
| Pesan bersih | 215.961 |
| Pesan tidak valid | 0 |
| Entri manifest | 123 |
| Anomali terdeteksi oleh `historical-etl` | 117 |

Rincian 117 anomali tersebut: 43 `duplicate`, 39 `gps_jump`, dan 35 `out_of_order`. Proses ETL juga mengisi 1.155 kunjungan signature dan 6 baris KPI rute ke `fleet_warehouse` secara idempoten (aman dijalankan ulang).

---

## 6. Hasil Deteksi Signature dan Peringkat Kinerja Rute

### 6.1 Aturan Deteksi

- **Geofence halte:** radius 50 m. Kedatangan dan keberangkatan baru dianggap sah setelah dua sampel berurutan terkonfirmasi, dengan timestamp sampel pertama pada saat transisi.
- **`late_arrival`:** jika bus tiba terlambat lebih dari 5 menit (300 detik), sistem memicu tepat satu alert.
- **`missed`:** jika bus belum tiba setelah melewati batas jadwal ditambah 5 menit, kunjungan dicatat sebagai terlewat. Kunjungan ini tetap dihitung dalam denominator *on-time rate*.
- **Keluar koridor (`off_corridor`):** bus dinyatakan keluar jika jarak minimum ke polyline koridor lebih dari 200 m selama 3 sampel berturut-turut. Bus dinyatakan pulih jika jaraknya 150 m atau kurang selama 3 sampel.

### 6.2 Ringkasan Hasil

Dari seluruh data di `fleet_warehouse.fact_stop_visit` dan `fleet_warehouse.fact_alert`:

- Tercatat **1.611** kunjungan halte.
- Tercatat **259** alert `late_arrival`, tepat sama dengan jumlah kunjungan berstatus `late` (rasio 1:1).
- Tercatat **0** alert keluar koridor, karena seluruh lintasan bus mengikuti geometri OSM koridornya tanpa penyimpangan lebih dari 200 m.

### 6.3 Statistik per Koridor

| Koridor | `on_time` | `late` | `missed` | Rata-rata Lateness `on_time` (dtk) | Rata-rata Lateness `late` (dtk) | Lateness Maksimum (dtk) | Alert `late_arrival` |
|---|---:|---:|---:|---:|---:|---:|---:|
| `R01` | 406 | 104 | 91 | 74,1 | 416,6 | 592 | 104 |
| `R02` | 389 | 84 | 88 | 55,4 | 410,5 | 605 | 84 |
| `R03` | 309 | 71 | 69 | 52,0 | 411,5 | 592 | 71 |

### 6.4 Peringkat Kinerja Koridor dan Arah

Peringkat diambil dari `fleet_warehouse.fact_route_kpi_7d` dengan rumus berikut:

> `on_time_rate` = kunjungan `on_time` ÷ seluruh kunjungan terjadwal

Jika nilainya sama, urutan ditentukan lebih dulu oleh rata-rata delay nonnegatif yang lebih kecil, lalu oleh jumlah `missed` yang lebih sedikit.

| Peringkat | Koridor | Arah | Kunjungan Terjadwal | `on_time` | `late` | `missed` | On-Time Rate (%) | Rata-rata Delay (dtk) |
|---:|---|---|---:|---:|---:|---:|---:|---:|
| 1 | `R02` | `IN` | 260 | 192 | 39 | 29 | 73,85 | 114,77 |
| 2 | `R01` | `IN` | 285 | 203 | 52 | 30 | 71,23 | 140,99 |
| 3 | `R03` | `IN` | 214 | 147 | 35 | 32 | 68,69 | 126,09 |
| 4 | `R03` | `OUT` | 222 | 149 | 36 | 37 | 67,12 | 120,77 |
| 5 | `R02` | `OUT` | 285 | 181 | 45 | 59 | 63,51 | 130,08 |
| 6 | `R01` | `OUT` | 300 | 187 | 52 | 61 | 62,33 | 154,33 |

---

## 7. Temuan Berbasis Data

### Temuan 1 — Kesenjangan kinerja antara rute terbaik dan terburuk

Rute terbaik adalah `R02-IN` dan rute terburuk adalah `R01-OUT`.

| Ukuran | `R02-IN` (terbaik) | `R01-OUT` (terburuk) |
|---|---:|---:|
| On-time rate | 73,85% | 62,33% |
| Rata-rata delay | 114,77 dtk | 154,33 dtk |
| Kunjungan `missed` | 29 | 61 |

Selisihnya 11,52 poin persen. Hasil ini menunjukkan bahwa evaluasi dengan denominator penuh (yang menyertakan `missed`) mengungkap penurunan keandalan layanan yang tidak akan terlihat jika kunjungan terlewat diabaikan.

### Temuan 2 — Arah `IN` lebih tepat waktu daripada arah `OUT` di semua koridor

| Koridor | On-time `IN` | On-time `OUT` | Selisih |
|---|---:|---:|---:|
| `R02` | 73,85% | 63,51% | +10,34 poin persen |
| `R01` | 71,23% | 62,33% | +8,90 poin persen |
| `R03` | 68,69% | 67,12% | +1,57 poin persen |

Pola ini terutama dipicu oleh lonjakan kunjungan `missed` pada arah `OUT`. Pada `R01`, arah `OUT` mencatat 61 kunjungan `missed` dibanding 30 pada arah `IN`. Pada `R02`, angkanya 59 dibanding 29. Keduanya hampir dua kali lipat. Karena itu, penyesuaian alokasi armada atau buffer jadwal sebaiknya difokuskan lebih dulu pada keberangkatan arah `OUT`.

### Temuan 3 — Faktor kondisi koridor pada jam sibuk lebih berpengaruh daripada panjang lintasan

`R01` adalah koridor terpendek (3.414,6 m, dibanding `R02` 4.390,7 m dan `R03` 4.829,0 m). Namun `R01` punya faktor kecepatan paling rendah (`0,85`). Faktor ini digabung dengan faktor jam sibuk pagi (`0,65` pada pukul 07.00–09.00 WIB). Akibatnya, `R01` mencatat:

- rata-rata keterlambatan tertinggi pada kunjungan `on_time` (**74,1 detik**),
- rata-rata keterlambatan tertinggi pada kunjungan `late` (**416,6 detik**),
- alert `late_arrival` terbanyak (**104 alert**).

Sebaliknya, `R03` punya lintasan terpanjang tetapi faktor kecepatannya `1,00`. Hasilnya, `R03` mencatat alert `late_arrival` paling sedikit (**71 alert**) dan rata-rata keterlambatan `on_time` paling rendah (**52,0 detik**).

### Temuan 4 — Sensitivitas detektor `gps_jump` dan pola okupansi yang masih statis

- **Sinkronisasi state.** Sebanyak 677 false positive pada `gps_jump` muncul ketika logika simulator diubah tanpa mereset `current_bus_position`. Ini menegaskan pentingnya menyinkronkan state awal pada sistem streaming yang bergantung pada posisi terakhir.
- **Okupansi konstan.** Agregat `fact_occupancy_15m` menunjukkan nilai tetap 18 penumpang pada 24 jendela 15 menit per koridor. Penyebabnya, `FleetSimulator._message` memakai nilai dasar okupansi yang tetap. Temuan ini menjadi dasar untuk mengembangkan variasi naik-turun penumpang yang lebih dinamis pada iterasi berikutnya.

---

## 8. Verifikasi Runtime dan Perbaikan Reprodusibilitas

Pengujian langsung di Docker Engine lokal menemukan dan menyelesaikan beberapa kendala kompatibilitas. Setelah perbaikan, seluruh stack bisa dijalankan dengan `docker compose up --build -d` dan divisualisasikan di Grafana (`http://localhost:3000`).

### 8.1 Autentikasi MySQL 8.4 dan Python 3.12

- Memperbarui `PyMySQL[rsa]==1.1.1` di `requirements.txt`, `Dockerfile.spark`, dan `Dockerfile.airflow` menyelesaikan kegagalan autentikasi `caching_sha2_password`.
- Memperbarui `kafka-python==2.0.6` menyelesaikan ketidakcocokan `six.moves` pada Python 3.12 di service `bridge`.

### 8.2 Inisialisasi MySQL dan Spark

- Menambahkan `--protocol=TCP -h 127.0.0.1` pada healthcheck MySQL di `docker-compose.yml` mencegah *race condition* sebelum port TCP 3306 siap.
- Membuat direktori `/home/spark/.ivy2/{cache,jars}` di `Dockerfile.spark` memperbaiki kegagalan resolusi dependensi Spark-Kafka.
- Menyesuaikan konversi `datetime.timedelta` untuk kolom `TIME` MySQL di `app/master_data.py`, dan memakai `isocalendar()[1]` di `app/quality_pipeline.py`, memastikan kompatibilitas penuh dengan Python 3.8 pada image `apache/spark:3.5.6-python3`.

### 8.3 Pergerakan Armada dan Visualisasi Peta Grafana

- **Perbaikan simulator.** Penghapusan *snapping* slot global 15 menit di `app/fleet_simulator.py` menghilangkan bug konvoi, yaitu bus menumpuk dan diam lama di terminal. Kini seluruh 25 bus tersebar mengikuti koridor menuju tiap halte (terverifikasi dengan 5 dari 5 tes lulus di `tests/test_fleet_simulator.py`).
- **Perbaikan dashboard** di `grafana/dashboards/fleet-live.json`:
  - Basemap diganti ke `osm-standard` (tidak perlu API key CARTO).
  - Marker bus diubah menjadi lingkaran solid merah (`#E11D48`, `opacity: 1`) dengan label `vehicle_id`.
  - Refresh dipercepat menjadi 2 detik.
  - Ditambahkan layer titik **Halte bus** (kotak biru `#1D4ED8`) dari `fleet_master.stop`.

---

## 9. Pernyataan Penggunaan AI

Asisten AI (**Antigravity / Gemini**) digunakan sebagai alat bantu untuk:

- merancang spesifikasi pipeline,
- menulis sebagian kode pendukung dan skenario pengujian,
- menelusuri kendala kompatibilitas runtime Docker, Spark, dan Grafana,
- menyusun dokumentasi dan laporan.

Seluruh kode, konfigurasi, hasil query basis data, dan temuan dalam laporan ini telah diperiksa, dijalankan, dan diverifikasi langsung oleh tim di lingkungan lokal.
