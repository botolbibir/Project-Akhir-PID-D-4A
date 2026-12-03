# 05: Menghasilkan analitik rute historis tujuh hari

**What to build:** Sebagai analis, proses backfill tujuh hari menjadi fakta kunjungan dan alert serta bandingkan performa koridor pada dashboard, sehingga sistem menjawab rute terbaik/terburuk dari seluruh kunjungan terjadwal.

**Blocked by:** 03: Menangani dan mengukur data telemetri kotor; 04: Merekam kunjungan halte dan event keluar koridor.

**Status:** resolved

- [x] Backfill waktu virtual ber-seed menyediakan tujuh hari data untuk 20 bus (sekitar 12,1 juta pesan dasar) di MongoDB tanpa replay seluruh volume melalui broker live.
- [x] DAG Airflow menjalankan ETL Pandas terjadwal, memeriksa dan menangani data quality, serta dapat mengisi ulang warehouse tanpa duplikasi.
- [x] Warehouse MySQL menyediakan star schema dengan grain `fact_stop_visit` satu kunjungan bus-ke-halte per perjalanan, `fact_alert`, ringkasan kualitas harian, dan dimensi kendaraan, rute/arah, halte, serta waktu.
- [x] Stream dan batch memakai kontrak fakta serta aturan signature yang konsisten; KPI historis hanya memasukkan jadwal dalam jendela tujuh hari dan memberi waktu untuk memfinalisasi kunjungan terakhir.
- [x] On-time rate memakai seluruh kunjungan terjadwal sebagai denominator dan kunjungan `on_time` sebagai numerator; rute terbaik/terburuk memakai tie-break delay nonnegatif rata-rata lalu jumlah `missed`.
- [x] Grafana menampilkan KPI historis tujuh hari untuk ketepatan waktu, keterlambatan, alert, kualitas data, tren okupansi, dan filter arah selain peta posisi terkini.

## Comments

- Suite unit: 25 tes lulus; tes integrasi Compose dilewati karena Docker tidak tersedia. Build image Airflow dan integrasi runtime warehouse belum dapat diverifikasi di lingkungan ini.
