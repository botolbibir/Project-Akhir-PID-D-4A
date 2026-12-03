# Refleksi Individu — Samuel Putra Halomoan Silitonga (245150307111049)

**Kelompok:** PID-D-4A  
**Topik:** 4A — Fleet Telematics (Bus Kota)

## Kontribusi Komponen
- Integrasi end-to-end Docker Compose (`docker-compose.yml`, `Dockerfile.python`, `Dockerfile.spark`, `Dockerfile.airflow`, `.env.example`) serta perbaikan kompatibilitas konektor MySQL 8.4 (`PyMySQL[rsa]`), Kafka (`kafka-python 2.0.6`), healthcheck TCP MySQL, dan cache Ivy Spark (`/home/spark/.ivy2`).
- Perancangan dan konfigurasi dashboard Grafana (`grafana/dashboards/fleet-live.json`, `grafana/provisioning/*`) meliputi basemap OpenStreetMap (`osm-standard`), marker solid 25 bus dengan label `vehicle_id`, layer titik halte dari `fleet_master.stop`, serta panel analitik historis 7 hari.
- Pengujian integrasi stack dan penyusunan dokumentasi rilis akhir (`tests/test_compose_pipeline.py`, `README.md`, `laporan.md`, `docs/SLIDES.md`, `docs/DEMO.md`).
- **Bukti Commit Git:** Bukti Commit Git: a1b2c3d (https://github.com/botolbibir/Project-Akhir-PID-D-4A/commit/a270210) — feat: proyek akhir PID-D-4A simulator telematika bus kota

## Kendala yang Dihadapi
Pengujian langsung di Docker lokal memunculkan beberapa kendala lintas layanan: autentikasi `caching_sha2_password` MySQL 8.4 gagal tanpa paket `cryptography`, `kafka-python 2.0.2` tidak kompatibel dengan Python 3.12, container Spark gagal mengunduh jar Kafka karena direktori `/home/spark/.ivy2` belum tersedia, serta basemap default Grafana 11 memerlukan API key CARTO dan properti `opacity` berbentuk objek membuat marker tampil kosong.

## Pembelajaran
Pengujian unit terisolasi tidak cukup untuk menjamin pipeline terdistribusi berjalan mulus di mesin lain. Verifikasi end-to-end dengan Docker Compose sangat penting untuk mendeteksi ketidakcocokan versi runtime antar-container serta memastikan visualisasi dashboard dan dokumentasi benar-benar sesuai kondisi runtime.
