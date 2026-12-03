# Proposal W1 - Fleet Telematics Bus Kota

## Topik dan tujuan

**Topik 4, Varian A: Bus Kota.** Proyek ini merancang simulator armada bus yang mengirim telemetri GPS dan penumpang, mendeteksi kedatangan/keterlambatan halte serta bus yang keluar koridor, dan menyajikan kinerja operasi selama tujuh hari.

Semua data operasional dihasilkan oleh simulator Python. Sistem berjalan lokal dengan Docker Compose; tidak memakai perangkat keras atau layanan cloud berbayar.

## Lingkup simulasi

- Wilayah: Bandung.
- Jaringan: tiga koridor simulasi ber-ID generik (`R01`-`R03`) yang mengikuti geometri jalan OpenStreetMap (OSM) statis. Ini bukan klaim sebagai rute resmi TMB. Lokasi halte, urutan, arah, dan jadwal dibuat untuk simulasi.
- Setiap koridor memiliki dua arah dengan geometri dan urutan halte terpisah, masing-masing 8 titik halte termasuk terminal awal dan akhir: 48 titik halte untuk seluruh jaringan.
- Armada: 20 bus, masing-masing ditugaskan ke satu koridor selama simulasi. Pembagian bus adalah 7/7/6 untuk `R01`/`R02`/`R03`.
- Rute, bentuk koridor, halte, urutan, jadwal, kendaraan, dan ambang aturan disimpan sebagai master data MySQL.
- Geometri OSM disiapkan sebagai snapshot lokal, dipotong ke wilayah yang dibutuhkan, dan diberi atribusi serta pemberitahuan lisensi ODbL. Data endpoint BEMO dan koordinat halte resmi tidak disalin karena ketentuan penggunaan/redistribusinya belum terverifikasi.

## Arsitektur yang diusulkan

```mermaid
flowchart LR
    BACKFILL["Simulator Python<br/>backfill virtual-time 7 hari"] --> MONGO["MongoDB<br/>pesan raw"]
    LIVE["Simulator Python<br/>live 20 bus x 1 Hz"] --> MQTT["MQTT"]
    OSM["Snapshot OSM statis<br/>dipotong ke Bandung"] --> MASTER["MySQL fleet_master<br/>bus, koridor, halte, jadwal, aturan"]
    MQTT --> BRIDGE["MQTT-Kafka bridge"]
    BRIDGE --> KAFKA["Kafka"]
    KAFKA --> MONGO
    KAFKA --> SPARK["Spark Structured Streaming"]
    MASTER --> SPARK
    SPARK --> CURRENT["MySQL current_bus_position"]
    SPARK --> WAREHOUSE["MySQL fleet_warehouse<br/>fact_stop_visit, fact_alert"]
    MONGO --> AIRFLOW["Airflow + ETL Pandas<br/>validasi dan data quality"]
    MASTER --> AIRFLOW
    AIRFLOW --> WAREHOUSE
    CURRENT --> GRAFANA["Grafana<br/>Geomap + KPI"]
    WAREHOUSE --> GRAFANA
```

Komponen stream tetap menjalankan jalur MQTT -> Kafka -> Spark untuk pemantauan langsung dan demo. Spark mengirim posisi valid terkini ke `current_bus_position`, serta event kunjungan halte dan alert ke `fact_stop_visit`/`fact_alert` di MySQL. Semua pesan stream disimpan utuh sebagai raw di MongoDB.

Backfill historis memakai waktu virtual dan seed yang tetap. Simulator mengisi MongoDB raw secara batch; Airflow/Pandas memvalidasi dan membentuk data warehouse tujuh hari. Jalur live dan batch memakai kontrak tabel serta aturan domain yang sama. Penulisan `fact_alert` memakai ID idempoten agar pemanggilan ulang DAG tidak menggandakan alert.

`fleet_master` dan `fleet_warehouse` adalah database terpisah pada MySQL yang sama. `current_bus_position` adalah tabel penyajian untuk peta langsung, bukan fakta star-schema.

## Layanan, jadwal, dan perilaku bus

- Jadwal layanan berulang setiap hari pukul 05.00-22.00 WIB, dengan keberangkatan terencana setiap 15 menit per arah. Slot terakhir sebelum layanan ditutup adalah 21.45; tidak ada keberangkatan baru mulai 22.00.
- Bus yang masih menjalankan trip pada pukul 22.00 menyelesaikan trip sampai terminal. Setelah itu bus parkir di terminal, menerbitkan posisi diam (`speed_kmh=0`) setiap detik, dan tidak menjalankan signature sampai layanan dibuka kembali.
- Satu `trip_id` adalah satu lintasan satu arah dari terminal ke terminal. Bus menunggu 5 menit di terminal sebelum berbalik arah.
- Jadwal kedatangan per halte dihitung dari jarak koridor dengan kecepatan rencana 20 km/jam dan dwell rencana 30 detik per halte.
- Kecepatan aktual dihitung dari `20 km/jam x faktor_waktu x faktor_koridor x noise`, dengan faktor jam sibuk 0,65 pada 07.00-09.00 dan 16.00-19.00, faktor koridor 0,85/0,95/1,00, serta noise pseudo-acak ber-seed 0,90-1,10. Kecepatan dijaga dalam rentang 0-60 km/jam.
- Dwell aktual adalah `min(90, 10 + 2 * (passengers_in + passengers_out))` detik. Jika bus terlambat, perjalanan berikutnya menunggu sampai bus menyelesaikan trip dan layover; keterlambatan dapat merambat.
- Jadwal dan layanan memakai waktu lokal `Asia/Jakarta` (WIB). Timestamp peristiwa disimpan sebagai UTC dan dikonversi ke WIB untuk perbandingan jadwal dan tampilan.

## Perangkat dan skema pesan

Ada 20 perangkat logis telemetri, satu per bus. Masing-masing menggabungkan GPS tracker dan penghitung penumpang, serta menerbitkan satu pesan per detik.

| Perangkat logis | Jumlah | Field | Rentang normal |
|---|---:|---|---|
| Telemetri bus gabungan (GPS tracker + penghitung penumpang terintegrasi) | 20 | `lat`, `lon`, `speed_kmh`, `heading`, `passengers_in`, `passengers_out`, `occupancy` | koordinat valid Bandung; 0-60 km/jam; heading dalam `[0, 360)` derajat; delta dan okupansi 0-80 orang |

Secara fisik setiap bus memiliki satu GPS tracker dan satu penghitung penumpang terintegrasi. Keduanya dikirim sebagai satu perangkat logis dan satu pesan per detik. Envelope pesan mempertahankan field wajib tugas (`device_id`, `device_type`, `vehicle_id`, `timestamp`, `data`) dan menambah konteks perjalanan serta ID untuk deduplikasi.

```json
{
  "message_id": "TEL-001:2026-11-20T02:15:02Z",
  "device_id": "TEL-001",
  "device_type": "bus_telematics",
  "vehicle_id": "BUS-001",
  "route_id": "R01",
  "direction_id": "OUT",
  "trip_id": "R01-OUT-BUS001-20261120T021500Z",
  "timestamp": "2026-11-20T02:15:02Z",
  "data": {
    "lat": -6.9147,
    "lon": 107.6098,
    "speed_kmh": 20.4,
    "heading": 270.0,
    "passengers_in": 0,
    "passengers_out": 0,
    "occupancy": 18
  }
}
```

`message_id` stabil untuk satu sampel; salinan duplikat mempertahankan ID dan payload yang sama. `passengers_in`/`passengers_out` adalah delta sampel, bukan counter kumulatif. Total perubahan pada satu kunjungan halte dikirim satu kali pada sampel keberangkatan; sampel lain selama bus diam mengirim nilai 0. `occupancy` adalah jumlah penumpang setelah perubahan, dibatasi 0-80; penumpang naik tidak dapat melebihi kapasitas tersisa dan penumpang turun tidak dapat melebihi okupansi saat itu.

## Signature dan aturan kualitas

### Geofencing dan ketepatan waktu

- Geofence setiap titik halte beradius 50 m.
- Kedatangan dikonfirmasi oleh dua sampel berurutan di dalam geofence; keberangkatan dikonfirmasi oleh dua sampel berurutan di luar setelah kedatangan. Timestamp event memakai sampel pertama pada transisi. Satu kunjungan menghasilkan paling banyak satu event tiba dan satu event berangkat.
- Satu late alert dibuat ketika bus benar-benar tiba lebih dari 5 menit setelah jadwal. Tepat 5 menit belum terlambat. Alert hanya dibuat sekali untuk kunjungan itu.
- Kunjungan yang belum tiba setelah melewati jadwal +5 menit berstatus sementara `missed` dan dihitung tidak tepat waktu, tanpa alert tambahan. Jika bus kemudian tiba, hasil akhir kunjungan menjadi `late`; alert terlambat dibuat saat kedatangan aktual. Hasil akhir satu kunjungan adalah `on_time`, `late`, atau `missed`.
- Event keluar koridor dihitung sebagai jarak minimum posisi ke polyline koridor yang ditugaskan. Alert dikonfirmasi bila jarak lebih dari 200 m selama 3 sampel berturut-turut; alert pulih setelah jarak 150 m atau kurang selama 3 sampel berturut-turut. Satu alert aktif mewakili satu episode keluar koridor.

### Injeksi dan penanganan data kotor

Tiga jenis data kotor disisipkan secara terkontrol, masing-masing pada 0,02% pesan dasar dengan seed tetap:

| Jenis | Bentuk injeksi | Deteksi dan penanganan |
|---|---|---|
| GPS jump | Koordinat berpindah 300-500 m dalam interval 1 detik, tanpa mengubah `speed_kmh` | Setelah pengurutan event time, tandai jika kecepatan implisit melebihi 80 km/jam. Raw dipertahankan; koordinat tidak mengubah posisi valid terakhir dan tidak memicu signature. |
| Out-of-order | Pesan ditahan 1-15 detik sebelum publish, dengan timestamp event asli | Bandingkan timestamp dengan high-water mark per bus; reorder dalam watermark 30 detik. Pesan yang melampaui watermark tidak masuk signature real-time, tetapi tetap raw, dilaporkan, dan dapat dipulihkan ETL historis jika valid. |
| Duplikat | Salinan identik menggunakan `message_id` yang sama | Simpan kedatangan raw; proses satu kali per `message_id` pada jalur bersih. |

Pada 12.096.000 pesan dasar untuk tujuh hari, 0,02% berarti sekitar 2.419 injeksi per jenis; duplikat menambah sekitar 2.419 kedatangan raw. Angka aktual yang dilaporkan berasal dari manifest, bukan perkiraan ini.

MongoDB mempertahankan pesan asli tanpa perubahan. Spark dan ETL membentuk jalur bersih terpisah sehingga raw dapat diaudit dan diproses ulang. Simulator juga menghasilkan manifest evaluasi terpisah yang memuat `message_id` dan jenis injeksi; label tidak dimasukkan ke payload dan tidak dibaca oleh detektor. Evaluator membandingkan manifest dengan hasil deteksi untuk menghitung jumlah disisipkan, tertangkap, terlewat, dan false positive. Ringkasan evaluasi disimpan per hari dan jenis anomali di warehouse.

### Kinerja rute

Peringkat menggunakan seluruh kunjungan halte terjadwal sebagai denominator:

`on_time_rate = kunjungan on_time / seluruh kunjungan terjadwal`

Kedatangan dengan delay sampai dengan 5 menit adalah `on_time`. Kunjungan tanpa kedatangan setelah lewat 5 menit adalah `missed` dan bukan `on_time`. Rute dengan on-time rate tertinggi adalah terbaik; yang terendah adalah terburuk. Tie-break memakai rata-rata delay nonnegatif pada kedatangan teramati, lalu jumlah `missed` yang lebih sedikit. Arah pergi dan pulang digabung untuk skor rute, tetapi dashboard tetap dapat memfilter per arah.

## Warehouse dan dashboard

| Tabel | Grain | Isi utama |
|---|---|---|
| `fact_stop_visit` | Satu kunjungan satu bus pada satu halte dalam satu `trip_id` | Jadwal dan aktual tiba/berangkat, delay, dwell, serta hasil akhir `on_time`/`late`/`missed` |
| `fact_alert` | Satu alert signature | Jenis alert, waktu, bus, koridor/arah, halte atau trip terkait, dan ID idempoten |
| `fact_data_quality_daily` | Satu hari, perangkat, dan jenis anomali | Disisipkan, tertangkap, terlewat, dan false positive |

Dimensi utama adalah `dim_vehicle`, `dim_route` (termasuk arah), `dim_stop`, dan `dim_time`. Posisi 1 Hz tetap berada di raw; posisi valid terbaru disajikan melalui `current_bus_position`. Dashboard Grafana memakai Geomap untuk peta bus terkini dan panel KPI historis tujuh hari untuk ketepatan waktu, keterlambatan, alert, kualitas data, serta tren okupansi. Replay lintasan GPS historis tidak termasuk lingkup.

## Pembagian peran W1

Nama anggota belum diberikan; ganti label berikut dengan nama anggota kelompok.

| Anggota | Peran | Tanggung jawab |
|---|---|---|
| Anggota 1 | Ingestion & Streaming | Simulator, MQTT, bridge Kafka, Spark Structured Streaming, event signature live |
| Anggota 2 | Storage & Warehouse | MongoDB raw, master data MySQL, star schema, pemuatan warehouse |
| Anggota 3 | Orchestration & Data Quality | Airflow, ETL Pandas, validasi, manifest dan evaluasi data kotor |
| Anggota 4 | Dashboard & Integration | Grafana, Docker Compose, integrasi end-to-end, validasi demo |

## Kriteria penerimaan proposal

- Menjalankan 20 bus simulasi, masing-masing satu pesan per detik.
- Menyimpan tujuh hari historis yang dapat diproses ulang melalui DAG Airflow.
- Menguji dan melaporkan tiga jenis data kotor yang disisipkan.
- Menunjukkan event tiba/berangkat, alert terlambat, dan alert keluar koridor pada stream; merekam event signature dalam warehouse.
- Menghasilkan analisis rute terbaik/terburuk dari tujuh hari data dengan rumus yang dinyatakan di atas.
- Menampilkan posisi bus terkini di peta dan analitik historis di dashboard.
- Menjalankan seluruh komponen lokal dengan Docker Compose tanpa layanan berbayar.

## Data dan atribusi

Geometri dasar diambil dari snapshot OpenStreetMap yang disimpan secara lokal. Catat tanggal snapshot dan cakupan pemotongan saat data diunduh, tampilkan atribusi OpenStreetMap contributors, dan penuhi ketentuan ODbL untuk data turunan. Data resmi BEMO tidak digunakan sebagai data proyek sampai ketentuan penggunaan dan redistribusinya terverifikasi.

Referensi:

- [OpenStreetMap copyright and licence](https://www.openstreetmap.org/copyright)
- [Daftar koridor Trans Metro Bandung dari operator](https://uptangkutan-bandung.id/news/trans-metro-bandung) (referensi konteks, bukan sumber data yang disalin)
