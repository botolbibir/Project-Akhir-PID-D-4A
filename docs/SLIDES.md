---
marp: true
paginate: true
---

# Simulator Telematika Bus Kota (Topik 4A)

**Kelompok PID-D-4A**  
Pengolahan dan Integrasi Data — Teknik Komputer, FILKOM Universitas Brawijaya (2026)

---

## 1. Masalah & Tujuan

- Membangun pipeline pengolahan dan integrasi data **lokal** berbasis Docker Compose untuk **25 bus kota simulasi** (1 Hz per bus, melebihi syarat minimal 20 kendaraan).
- Mengalirkan telemetri real-time melalui **MQTT → Kafka → Spark Structured Streaming**, menyimpan raw di **MongoDB**, dan memuat star schema ke **MySQL**.
- Mendeteksi event halte (geofence 50 m), keterlambatan (> 5 menit), dan keluar koridor (> 200 m / 3 sampel), serta membandingkan kinerja 3 koridor simulasi Bandung di **Grafana**.

---

## 2. Lingkup Simulasi & Sumber Data OSM

- **Wilayah:** Bandung — 3 koridor sintetis (`R01` 3,41 km; `R02` 4,39 km; `R03` 4,83 km), 2 arah (`OUT`/`IN`), 8 halte per arah (**48 halte**), **25 bus** (9/8/8).
- **Jadwal:** 05.00–22.00 WIB, kecepatan rencana 20 km/jam, dwell rencana 30 dtk, layover terminal 5 menit.
- **Atribusi & Lisensi:** Geometri jalan berasal dari snapshot Overpass API `2026-11-27T06:39:52Z` (`-6.96, 107.57, -6.87, 107.67`), `© OpenStreetMap contributors`, lisensi **ODbL 1.0**. Koridor & halte bersifat sintetis, **bukan rute resmi TMB**.

---

## 3. Arsitektur End-to-End

- **Jalur Live:** `Simulator Python (25 bus x 1 Hz)` → `MQTT Mosquitto` → `Bridge Python` → `Kafka (bus-telemetry)` → `Spark 3.5.6 Structured Streaming` → `MongoDB (raw & clean)` + `MySQL (fleet_serving & fleet_warehouse)`.
- **Jalur Historis:** `Historical Backfill (virtual-time batch)` → `MongoDB (historical_raw_telemetry)` → `Airflow / Pandas ETL` → `MySQL (fleet_warehouse)`.
- **Visualisasi:** `Grafana 11.4` membaca `fleet_serving.current_bus_position` (peta live OSM + titik halte) dan `fleet_warehouse` (KPI & alert).

---

## 4. Star Schema & Data Quality

- **Dimensi:** `dim_vehicle`, `dim_route_direction`, `dim_stop`, `dim_time`.
- **Fakta:** `fact_stop_visit` (grain 1 kunjungan bus-halte/trip), `fact_alert` (idempoten), `fact_data_quality_daily`, `fact_historical_data_quality_daily`, `fact_occupancy_15m`, `fact_route_kpi_7d`.
- **Data Quality (Injeksi 0,02% per jenis):**
  - Live (`70.551` raw): `duplicate` 11/11 (0 FP), `out_of_order` 9/10 (0 FP), `gps_jump` 13/13 (677 FP saat ubah jadwal sebelum reset state).
  - Historis 3 jam (`216.043` raw): 117 anomali terdeteksi (43 `duplicate`, 39 `gps_jump`, 35 `out_of_order`), 0 pesan tidak valid.

---

## 5. Hasil Signature & Peringkat Rute

| Rank | Koridor-Arah | Terjadwal | On-Time | Late | Missed | On-Time Rate | Avg Delay (dtk) |
|---:|---|---:|---:|---:|---:|---:|---:|
| 1 | `R02-IN` | 260 | 192 | 39 | 29 | **73,85%** | 114,77 |
| 2 | `R01-IN` | 285 | 203 | 52 | 30 | 71,23% | 140,99 |
| 3 | `R03-IN` | 214 | 147 | 35 | 32 | 68,69% | 126,09 |
| 4 | `R03-OUT` | 222 | 149 | 36 | 37 | 67,12% | 120,77 |
| 5 | `R02-OUT` | 285 | 181 | 45 | 59 | 63,51% | 130,08 |
| 6 | `R01-OUT` | 300 | 187 | 52 | 61 | **62,33%** | 154,33 |

Total `1.603` kunjungan halte dan `259` `late_arrival` alert (konsisten 1:1 dengan kunjungan `late`); `0` alert keluar koridor.

---

## 6. Temuan Utama Berbasis Data

1. **Rute terbaik vs terburuk:** `R02-IN` (73,85%) unggul 11,52 poin persen atas `R01-OUT` (62,33%), menunjukkan pentingnya memasukkan `missed` pada denominator *on-time rate*.
2. **Asimetri arah `IN` vs `OUT`:** Di semua koridor, arah `IN` lebih tepat waktu daripada `OUT` (selisih terbesar di `R02` +10,34% dan `R01` +8,90% akibat lonjakan `missed` di arah `OUT`).
3. **Faktor koridor > panjang lintasan:** Meski `R01` paling pendek (3,41 km), faktor kecepatan `0,85` saat jam sibuk pagi (`0,65`) menghasilkan delay tertinggi (416,6 dtk pada kunjungan `late`) dan alert terbanyak (104).

---

## 7. Demo Live (≤ 5 Menit)

1. `docker compose ps` — seluruh service core stack aktif & healthy.
2. Bukti aliran data: MongoDB `raw_telemetry` → MySQL `current_bus_position` & `fact_stop_visit`.
3. Dashboard Grafana (`http://localhost:3000`): 25 bus merah solid bergerak menyebar menuju 48 halte biru di peta OSM Bandung + panel KPI historis & kualitas data.

*(Atribusi peta & geometri: © OpenStreetMap contributors, ODbL 1.0 — bukan rute resmi TMB.)*
