## Refleksi Individu — Made Nugraha Pradnyana (245150307111012)

**Kelompok:** PID-D-4A  
**Topik:** 4A — Fleet Telematics (Bus Kota)

## Kontribusi Komponen
- Perancangan dan inisialisasi skema basis data MySQL (`fleet_master`, `fleet_serving`, dan star schema `fleet_warehouse`) serta modul seeding master data koridor, halte, kendaraan, dan jadwal (`mysql/init/01-schemas.sql`, `app/master_data.py`).
- Implementasi injeksi dan deteksi 3 jenis data kotor (`duplicate`, `out_of_order`, `gps_jump`), evaluasi manifest *injected vs caught*, serta detektor signature geofencing halte 50 m, keterlambatan > 5 menit, dan keluar koridor > 200 m (`app/data_quality.py`, `app/signatures.py`, `app/quality_pipeline.py`).
- Implementasi backfill historis berwaktu virtual ke MongoDB, ETL Pandas idempoten, perhitungan peringkat rute 7 hari, orkestrasi DAG Airflow (`app/historical_backfill.py`, `app/historical_etl.py`, `app/route_analytics.py`, `dags/seven_day_route_analytics.py`), serta suite pengujian unit terkait (`tests/test_data_quality.py`, `tests/test_signatures.py`, `tests/test_historical_backfill.py`, `tests/test_route_analytics.py`).
- **Bukti Commit Git:** _[https://github.com/botolbibir/Project-Akhir-PID-D-4A/commit/04d03e9]_

## Kendala yang Dihadapi
Muncul perbedaan tipe data saat membaca MySQL melalui PyMySQL di runtime Python 3.8 container Spark: kolom `TIME` dikembalikan sebagai `datetime.timedelta` (bukan `datetime.time`), `date.isocalendar()` mengembalikan tuple biasa sehingga `.week` gagal diakses, serta ringkasan backfill sempat gagal diserialisasi ke JSON karena memuat objek `datetime`. Selanjutnya pada perangkat mengalami stuck ketika pengerjaan karena membutuhkan penyimpanan yang banyak dan memakan RAM

## Pembelajaran
Pemisahan jalur raw di MongoDB dari jalur bersih dan star schema di MySQL dengan kunci idempoten sangat membantu saat perlu menjalankan ulang ETL tanpa menggandakan fakta atau alert. Selain itu, memasukkan kunjungan `missed` ke dalam denominator *on-time rate* memberikan gambaran kinerja rute yang jauh lebih objektif.
