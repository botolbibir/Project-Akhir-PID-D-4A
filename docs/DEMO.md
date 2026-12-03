# Panduan Demo Langsung (≤ 5 Menit) & Video Cadangan

## Tautan Video Demo Cadangan
- **URL Video (maks. 5 menit):** _[Isi tautan Google Drive / YouTube unlisted sebelum pengumpulan akhir]_
- **Durasi Target:** 4–5 menit

---

## Alur Demo (Total ~4,5 Menit)

### 1. Menjalankan & Cek Status Stack (0:00 – 0:45)
Jalankan dari folder proyek (asumsi image sudah ter-build):
```bash
docker compose up -d
docker compose ps
```
Tunjukkan bahwa `mysql`, `mqtt`, `kafka`, `mongo`, `bridge`, `stream`, `publisher`, dan `grafana` berstatus `Up` / `healthy`.

### 2. Bukti Aliran Raw & Kualitas Data (0:45 – 1:45)
Tunjukkan pesan raw di MongoDB serta evaluasi *injected vs caught* di MySQL:
```bash
docker compose exec mongo mongosh bus_fleet --quiet --eval 'db.raw_telemetry.findOne({}, {_id: 0})'
docker compose exec mysql sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" fleet_warehouse -e "SELECT * FROM fact_data_quality_daily ORDER BY quality_date DESC, anomaly_type;"'
```

### 3. Bukti Posisi Live, Kunjungan Halte & KPI Rute (1:45 – 2:45)
```bash
docker compose exec mysql sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" fleet_serving -e "SELECT vehicle_id, route_id, direction_id, ROUND(latitude,5) AS lat, ROUND(longitude,5) AS lon, speed_kmh, service_status FROM current_bus_position ORDER BY vehicle_id LIMIT 8;"'
docker compose exec mysql sh -c 'mysql -uroot -p"$MYSQL_ROOT_PASSWORD" fleet_warehouse -e "SELECT route_id, direction_id, scheduled_visits, ROUND(on_time_rate*100,2) AS on_time_pct, average_delay_seconds, missed_visits, best_rank FROM fact_route_kpi_7d ORDER BY best_rank;"'
```

### 4. Dashboard Grafana Live & Historis (2:45 – 4:30)
Buka **http://localhost:3000** (user `admin`, password `local-demo-password`), lalu buka dashboard **Armada Bus Kota — Live dan Historis**:
- Tunjukkan peta OpenStreetMap Bandung dengan 25 bus (lingkaran merah solid + label `BUS-xxx`) yang bergerak otomatis tiap 2 detik menuju titik halte (kotak biru).
- Arahkan kursor ke salah satu bus untuk menampilkan tooltip (`vehicle_id`, koridor, arah, kecepatan, okupansi, status layanan).
- Gulir ke bawah untuk menunjukkan tabel kunjungan halte terbaru, alert signature, ringkasan kualitas data, serta peringkat koridor 7 hari (filter `Arah`: `All` / `IN` / `OUT`).
