# Laporan Proyek Akhir — Simulator Telematika Bus Kota (Topik 4A)

**Mata Kuliah:** Pengolahan dan Integrasi Data  
**Kelompok:** PID-D-4A  
**Program Studi:** Teknik Komputer, Fakultas Ilmu Komputer, Universitas Brawijaya  
**Tahun:** 2026

---

## 1. Ringkasan Proyek dan Lingkup Simulasi

Proyek ini membangun pipeline pengolahan dan integrasi data end-to-end secara lokal menggunakan Docker Compose untuk memantau 25 bus kota simulasi pada tiga koridor di wilayah Bandung. Seluruh komponen berjalan tanpa perangkat keras fisik maupun layanan cloud berbayar, mencakup pembangkitan telemetri GPS dan penumpang secara deterministik ber-seed, aliran data real-time, penyimpanan data mentah, pembersihan dan evaluasi kualitas data, deteksi event operasional (signature), pemrosesan batch historis ke data warehouse berbentuk star schema, serta visualisasi peta live dan analitik kinerja rute pada Grafana.

Jaringan simulasi terdiri atas tiga koridor generik (`R01`, `R02`, dan `R03`) yang masing-masing memiliki dua arah perjalanan (`OUT` dan `IN`) serta delapan titik halte termasuk terminal awal dan akhir, sehingga total terdapat 48 titik halte. Panjang lintasan satu arah untuk `R01`, `R02`, dan `R03` berturut-turut adalah 3.414,6 m, 4.390,7 m, dan 4.829,0 m. Sebanyak 25 bus ditugaskan secara tetap pada ketiga koridor dengan komposisi 9 bus pada `R01`, 8 bus pada `R02`, dan 8 bus pada `R03` (melebihi syarat minimum 20 kendaraan). Setiap bus menerbitkan satu pesan gabungan per detik (1 Hz), termasuk saat berhenti atau parkir di terminal. Jadwal layanan menggunakan zona waktu `Asia/Jakarta` (WIB) pukul 05.00–22.00 setiap hari dengan headway terencana 15 menit, kecepatan rencana 20 km/jam, dwell rencana 30 detik per halte, serta layover terminal 5 menit sebelum berbalik arah.

Geometri jalan koridor diturunkan dari snapshot statis OpenStreetMap (OSM) lokal yang diekstrak melalui Overpass API pada `2026-11-27T06:39:52Z` dalam bounding box `-6.96, 107.57, -6.87, 107.67` (jalan primer, sekunder, tersier, dan *unclassified*) dan disimpan pada [`data/bandung_osm_routes.geojson`](data/bandung_osm_routes.geojson). Data turunan ini membawa atribusi `© OpenStreetMap contributors` dan mematuhi lisensi Open Database License (ODbL) 1.0 sebagaimana tercatat pada [`data/OSM-SOURCE.md`](data/OSM-SOURCE.md). Koridor, halte, dan jadwal yang digunakan bersifat sintetis untuk keperluan simulasi dan tidak diklaim sebagai rute resmi Trans Metro Bandung (TMB).

---

## 2. Arsitektur Sistem

Sistem memisahkan jalur streaming real-time untuk pemantauan langsung dari jalur batch historis untuk analitik multi-hari agar pemrosesan ulang data sejarah tidak membebani broker live maupun memundurkan state bus yang sedang beroperasi. Kedua jalur tetap mengacu pada master data yang sama di `fleet_master` serta aturan domain dan kontrak tabel yang identik di `fleet_warehouse`.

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

Pada jalur live, service `publisher` membaca master data dari MySQL lalu menerbitkan pesan telemetri setiap detik ke broker MQTT (`eclipse-mosquitto:2.0.20`). Service `bridge` meneruskan pesan dari MQTT ke topik Kafka `bus-telemetry` (`confluentinc/cp-kafka:7.7.1`, 3 partisi). Service `stream` menjalankan Apache Spark 3.5.6 Structured Streaming yang menyimpan seluruh kedatangan asli tanpa modifikasi ke koleksi MongoDB `raw_telemetry`, menyaring data kotor ke `clean_telemetry`, menghitung agregat kecepatan 1 menit dan 15 menit, memperbarui posisi valid terbaru setiap bus ke `fleet_serving.current_bus_position`, serta mencatat fakta kunjungan halte, alert signature, dan ringkasan kualitas data harian ke `fleet_warehouse`. Pada jalur historis, `historical-backfill` menghasilkan data batch berwaktu virtual langsung ke `historical_raw_telemetry` di MongoDB, kemudian `historical-etl` (yang juga dijadwalkan harian melalui DAG Airflow `bus_kota_seven_day_route_analytics`) memproses batch Pandas untuk mengisi ulang fakta warehouse, agregat okupansi 15 menit, dan snapshot KPI rute di `fact_route_kpi_7d`.

---

## 3. Skema Pesan Telemetri

Setiap bus direpresentasikan oleh satu perangkat logis bertipe `bus_telematics` yang menggabungkan pembacaan GPS dan penghitung penumpang dalam satu envelope JSON. Timestamp peristiwa selalu disimpan dalam format UTC ISO-8601 (`Z`) dan dikonversi ke WIB saat dibandingkan dengan jadwal layanan. Field `message_id` dibentuk secara deterministik dari pasangan `device_id` dan timestamp agar pesan duplikat dapat dikenali secara eksak tanpa kehilangan salinan mentahnya di MongoDB.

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

Seluruh nilai payload dijaga dalam batas fisik operasi: kecepatan pada rentang `0–60 km/jam`, heading pada `[0, 360)` derajat, serta jumlah penumpang `occupancy` pada rentang `0–80` orang. Delta `passengers_in` dan `passengers_out` hanya dikirim satu kali per kunjungan halte agar deduplikasi dan pemrosesan ulang tidak menggandakan perhitungan penumpang.

---

## 4. Desain Basis Data dan Star Schema Warehouse

MySQL 8.4 memisahkan tiga skema sesuai perannya, yang diinisialisasi melalui [`mysql/init/01-schemas.sql`](mysql/init/01-schemas.sql). Database `fleet_master` berfungsi sebagai acuan operasional tunggal yang menyimpan tabel `corridor`, `route_direction`, `stop`, `vehicle`, `service_schedule`, dan `rule_threshold`. Database `fleet_serving` hanya menyimpan tabel `current_bus_position` (kunci primer `vehicle_id`) agar peta live Grafana cukup membaca 25 baris terbaru tanpa memindai riwayat GPS mentah.

Database `fleet_warehouse` menerapkan desain star schema dengan empat tabel dimensi dan enam tabel/tampilan fakta untuk analitik operasional maupun audit kualitas data.

| Kelompok | Tabel / View | Grain & Fungsi Utama |
|---|---|---|
| Dimensi | `dim_vehicle` | Identitas bus (`vehicle_id`, `device_id`, koridor penugasan, kapasitas) |
| Dimensi | `dim_route_direction` | Kombinasi koridor dan arah (`route_id`, `direction_id`, panjang koridor, faktor kecepatan) |
| Dimensi | `dim_stop` | Titik halte (`stop_id`, urutan, koordinat, jarak kumulatif, penanda terminal) |
| Dimensi | `dim_time` | Kalender harian (tanggal, tahun, kuartal, bulan, minggu ISO, nama hari) |
| Fakta | `fact_stop_visit` | 1 baris per kunjungan bus-ke-halte pada 1 perjalanan (`visit_id` idempoten); memuat jadwal, kedatangan, keberangkatan, `lateness_seconds`, dan status akhir (`on_time`, `late`, `missed`) |
| Fakta | `fact_alert` (view atas `fact_signature_alert`) | 1 baris per episode alert (`late_arrival` atau `off_corridor`) dengan ID idempoten agar eksekusi ulang ETL tidak menggandakan alert |
| Fakta | `fact_data_quality_daily` & `fact_historical_data_quality_daily` | Ringkasan harian per jenis anomali (`injected_count`, `caught_count`, `missed_count`, `false_positive_count`) untuk jalur live dan historis |
| Fakta | `fact_occupancy_15m` | Agregat rata-rata dan maksimum okupansi per koridor, arah, dan jendela 15 menit |
| Fakta | `fact_route_kpi_7d` | Snapshot peringkat dan KPI rute (`scheduled_visits`, `on_time_rate`, `average_delay_seconds`, `missed_visits`, `best_rank`, `worst_rank`) |

---

## 5. Evaluasi Kualitas Data (Injected vs Caught)

Simulator menyisipkan tiga jenis anomali secara deterministik dengan laju 0,02% per jenis dan mencatat label kebenarannya ke koleksi manifest terpisah (`injection_manifest` untuk live dan `historical_injection_manifest` untuk backfill) tanpa membocorkannya ke payload. Anomali `gps_jump` memindahkan koordinat sejauh 300–500 m dalam 1 detik dan dideteksi melalui kecepatan implisit > 80 km/jam tanpa mengubah posisi valid terakhir. Anomali `out_of_order` menahan pengiriman pesan selama 1–15 detik dengan timestamp asli dan ditangani melalui pengurutan event time dalam watermark 30 detik. Anomali `duplicate` mengirim salinan identik dengan `message_id` sama yang tetap disimpan di raw tetapi hanya diproses sekali di jalur bersih.

Pengujian jalur live mengumpulkan **70.551** pesan raw di MongoDB (`69.850` pesan bersih dan `34` entri manifest) dengan ringkasan evaluasi harian pada `fleet_warehouse.fact_data_quality_daily` sebagai berikut:

| Tanggal | Jenis Anomali | Disisipkan (`injected`) | Tertangkap (`caught`) | Terlewat (`missed`) | False Positive |
|---|---|---:|---:|---:|---:|
| 2026-12-03 | `duplicate` | 11 | 11 | 0 | 0 |
| 2026-12-03 | `out_of_order` | 10 | 9 | 1 | 0 |
| 2026-12-03 | `gps_jump` | 13 | 13 | 0 | 677 |

Pada jalur live, detektor mencapai recall **100%** untuk `duplicate` (11/11) dan `gps_jump` (13/13), serta **90%** untuk `out_of_order` (9/10) tanpa false positive pada `duplicate` dan `out_of_order`. Nilai **677 false positive** pada `gps_jump` bukan disebabkan kegagalan ambang 80 km/jam pada kondisi normal, melainkan akibat pembaruan logika jadwal simulator di tengah sesi live sebelum tabel `current_bus_position` di-reset; perubahan posisi awal bus yang meloncat antar-segmen koridor terdeteksi dengan benar sebagai kecepatan implisit di atas 80 km/jam terhadap state lama sebelum akhirnya state disinkronkan ulang.

Pada jalur historis, pengujian backfill berwaktu virtual selama 3 jam mencakup periode sebelum dan selama jam sibuk pagi (`2026-12-02T23:30:00Z` hingga `2026-12-03T02:30:00Z`, setara 06.30–09.30 WIB) menghasilkan **216.043** pesan raw di MongoDB (`215.961` pesan bersih, `0` pesan tidak valid, dan `123` entri manifest). Proses `historical-etl` mendeteksi **117** anomali yang terdiri atas 43 `duplicate`, 39 `gps_jump`, dan 35 `out_of_order`, sekaligus mengisi 1.155 kunjungan signature dan 6 baris KPI rute ke `fleet_warehouse` secara idempoten.

---

## 6. Hasil Deteksi Signature dan Peringkat Kinerja Rute

Detektor signature menerapkan geofence halte beradius 50 m dengan konfirmasi dua sampel berurutan untuk kedatangan dan keberangkatan menggunakan timestamp sampel pertama pada transisi. Kunjungan dengan keterlambatan lebih dari 5 menit (300 detik) saat tiba memicu tepat satu `late_arrival` alert, sedangkan kunjungan yang belum tiba melewati batas jadwal + 5 menit dicatat sebagai `missed` dan tetap dimasukkan dalam denominator *on-time rate*. Deteksi keluar koridor memeriksa jarak minimum ke polyline koridor dengan ambang > 200 m selama 3 sampel berturut-turut dan pemulihan ≤ 150 m selama 3 sampel.

Dari seluruh data yang terproses ke `fleet_warehouse.fact_stop_visit` dan `fleet_warehouse.fact_alert`, tercatat **1.603** kunjungan halte dan **259** `late_arrival` alert (konsisten tepat 1:1 dengan total 259 kunjungan berstatus `late`), serta **0** alert keluar koridor karena seluruh lintasan bus mengikuti geometri OSM koridornya tanpa penyimpangan melebihi 200 m.

| Koridor | Status `on_time` | Status `late` | Status `missed` | Rata-rata Lateness `on_time` (dtk) | Rata-rata Lateness `late` (dtk) | Lateness Maksimum (dtk) | `late_arrival` Alert |
|---|---:|---:|---:|---:|---:|---:|---:|
| `R01` | 406 | 104 | 91 | 74,1 | 416,6 | 592 | 104 |
| `R02` | 389 | 84 | 88 | 55,4 | 410,5 | 605 | 84 |
| `R03` | 309 | 71 | 69 | 52,0 | 411,5 | 592 | 71 |

Peringkat kinerja koridor dan arah dari `fleet_warehouse.fact_route_kpi_7d` (berdasarkan rumus `on_time_rate = kunjungan on_time / seluruh kunjungan terjadwal`, dengan *tie-break* rata-rata delay nonnegatif lalu jumlah `missed` paling sedikit) ditunjukkan pada tabel berikut:

| Peringkat Terbaik | Koridor | Arah | Kunjungan Terjadwal | `on_time` | `late` | `missed` | On-Time Rate (%) | Rata-rata Delay (dtk) |
|---:|---|---|---:|---:|---:|---:|---:|---:|
| 1 | `R02` | `IN` | 260 | 192 | 39 | 29 | 73,85 | 114,77 |
| 2 | `R01` | `IN` | 285 | 203 | 52 | 30 | 71,23 | 140,99 |
| 3 | `R03` | `IN` | 214 | 147 | 35 | 32 | 68,69 | 126,09 |
| 4 | `R03` | `OUT` | 222 | 149 | 36 | 37 | 67,12 | 120,77 |
| 5 | `R02` | `OUT` | 285 | 181 | 45 | 59 | 63,51 | 130,08 |
| 6 | `R01` | `OUT` | 300 | 187 | 52 | 61 | 62,33 | 154,33 |

---

## 7. Temuan Berbasis Data

Temuan pertama adalah **kesenjangan kinerja yang jelas antara koridor terbaik (`R02-IN`) dan terburuk (`R01-OUT`)**. Pada jendela analisis yang sama, `R02-IN` mencapai *on-time rate* **73,85%** dengan rata-rata delay terendah (**114,77 detik**) dan hanya 29 kunjungan `missed`, sementara `R01-OUT` berada di posisi terbawah dengan *on-time rate* **62,33%**, rata-rata delay tertinggi (**154,33 detik**), dan 61 kunjungan `missed`. Selisih sebesar 11,52 poin persen tersebut menunjukkan bahwa evaluasi berbasis denominator penuh (menyertakan `missed`) mengungkap penurunan reliabilitas layanan yang tidak akan terlihat jika kunjungan terlewat diabaikan.

Temuan kedua adalah **asimetri ketepatan waktu antara arah `IN` dan arah `OUT` pada seluruh koridor**. Di ketiga koridor, perjalanan arah `IN` secara konsisten lebih tepat waktu dibandingkan arah `OUT`: `R02` berbeda +10,34 poin persen (73,85% vs 63,51%), `R01` berbeda +8,90 poin persen (71,23% vs 62,33%), dan `R03` berbeda +1,57 poin persen (68,69% vs 67,12%). Pola ini terutama dipicu oleh melonjaknya jumlah kunjungan `missed` pada arah `OUT` (masing-masing hampir dua kali lipat pada `R01-OUT` sebesar 61 vs 30 dan `R02-OUT` sebesar 59 vs 29), sehingga penyesuaian alokasi armada atau buffer jadwal sebaiknya difokuskan pada keberangkatan arah `OUT` terlebih dahulu.

Temuan ketiga adalah **dampak faktor koridor pada jam sibuk lebih dominan dibanding panjang lintasan**. Meskipun `R01` merupakan koridor terpendek (3.414,6 m dibandingkan `R02` 4.390,7 m dan `R03` 4.829,0 m), faktor kecepatan `R01` yang paling rendah (`0,85`) saat dikombinasikan dengan faktor jam sibuk pagi (`0,65` pada 07.00–09.00 WIB) membuat `R01` menghasilkan rata-rata keterlambatan tertinggi baik pada kunjungan `on_time` (**74,1 detik**) maupun kunjungan `late` (**416,6 detik**) serta memicu `late_arrival` alert terbanyak (**104 alert**). Sebaliknya, `R03` yang lintasannya paling panjang tetapi memiliki faktor kecepatan `1,00` justru mencatat jumlah `late_arrival` paling sedikit (**71 alert**) dan rata-rata keterlambatan `on_time` paling rendah (**52,0 detik**).

Temuan keempat adalah **sensitivitas detektor `gps_jump` terhadap lonjakan state lintas sesi serta pola okupansi yang masih statis**. Tercatatnya 677 false positive pada `gps_jump` saat logika simulator diubah tanpa mereset `current_bus_position` menegaskan pentingnya sinkronisasi state awal pada sistem streaming berbasis posisi terakhir. Selain itu, agregat `fact_occupancy_15m` menunjukkan nilai konstan 18 penumpang pada 24 jendela 15 menit per koridor karena `FleetSimulator._message` menetapkan nilai dasar okupansi tetap; temuan ini menjadi dasar pengembangan variasi naik-turun penumpang yang lebih dinamis pada iterasi berikutnya.

---

## 8. Verifikasi Runtime dan Perbaikan Reprodusibilitas

Pengujian langsung pada Docker Engine lokal mengungkap dan menyelesaikan beberapa kendala kompatibilitas runtime sehingga stack dapat dijalankan penuh dengan `docker compose up --build -d` dan divisualisasikan di Grafana (`http://localhost:3000`):

1. **Autentikasi MySQL 8.4 dan Python 3.12**: Pembaruan `PyMySQL[rsa]==1.1.1` pada `requirements.txt`, `Dockerfile.spark`, dan `Dockerfile.airflow` menyelesaikan kegagalan autentikasi `caching_sha2_password`, sementara pembaruan `kafka-python==2.0.6` menyelesaikan ketidakcocokan `six.moves` pada Python 3.12 di service `bridge`.
2. **Inisialisasi MySQL dan Spark**: Penambahan `--protocol=TCP -h 127.0.0.1` pada healthcheck MySQL di `docker-compose.yml` mencegah *race condition* sebelum port TCP 3306 siap. Di `Dockerfile.spark`, pembuatan direktori `/home/spark/.ivy2/{cache,jars}` memperbaiki kegagalan resolusi dependensi Spark-Kafka. Penyesuaian konversi `datetime.timedelta` untuk kolom `TIME` MySQL di `app/master_data.py` serta penggunaan `isocalendar()[1]` di `app/quality_pipeline.py` memastikan kompatibilitas penuh dengan runtime Python 3.8 pada image `apache/spark:3.5.6-python3`.
3. **Pergerakan Armada dan Visualisasi Peta Grafana**: Penghapusan *snapping* slot global 15 menit pada `app/fleet_simulator.py` menghilangkan bug konvoi bus yang menumpuk dan diam lama di terminal sehingga seluruh 20 bus tersebar mengikuti koridor menuju tiap halte (terverifikasi 5/5 tes lulus pada `tests/test_fleet_simulator.py`). Di `grafana/dashboards/fleet-live.json`, basemap diganti ke `osm-standard` (bebas API key CARTO), marker bus diubah menjadi lingkaran solid merah (`#E11D48`, `opacity: 1`) dengan label `vehicle_id`, refresh dipercepat menjadi 2 detik, serta ditambahkan layer titik **Halte bus** (kotak biru `#1D4ED8`) dari `fleet_master.stop`.

---

## 9. Pernyataan Penggunaan AI

Dalam pengerjaan proyek ini, asisten AI (**Antigravity / Gemini**) digunakan sebagai alat bantu pada bagian perancangan spesifikasi pipeline, penulisan sebagian kode pendukung dan skenario pengujian, penelusuran kendala kompatibilitas runtime Docker/Spark/Grafana, serta penyusunan dokumentasi dan laporan. Seluruh kode, konfigurasi, hasil query basis data, dan temuan yang tercantum dalam laporan ini telah diperiksa, dijalankan, dan diverifikasi secara langsung oleh tim pada lingkungan lokal.
