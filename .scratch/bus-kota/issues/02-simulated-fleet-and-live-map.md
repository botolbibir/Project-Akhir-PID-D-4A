# 02: Menampilkan armada bus simulasi pada peta

**What to build:** Sebagai operator armada, pantau 20 bus simulasi pada koridor dan halte Bandung sintetis serta lihat posisi valid terkini mereka pada peta, sehingga jaringan dan telemetri live mewakili operasi bus kota.

**Blocked by:** 01: Menjalankan pipeline telemetri lokal.

**Status:** resolved

- [x] Master data MySQL menyediakan tiga koridor simulasi ber-ID generik, dua arah per koridor, delapan halte per arah, geometri, urutan, jadwal, penugasan bus, dan ambang yang diperlukan.
- [x] Geometri dasar menggunakan snapshot OSM Bandung yang diberi atribusi; data simulasi tidak dinyatakan sebagai rute resmi TMB.
- [x] Simulator ber-seed menggerakkan 20 bus dengan pembagian koridor 7/7/6 dan menghasilkan satu pesan gabungan per bus per detik.
- [x] Pesan memuat konteks koridor, arah, perjalanan satu arah, waktu UTC, koordinat, kecepatan, heading, delta penumpang, dan okupansi 0–80; jadwal menggunakan WIB.
- [x] Pesan bus parkir tetap diterbitkan pada laju 1 Hz di luar jam layanan, dan perjalanan aktif diselesaikan sebelum bus parkir.
- [x] Posisi valid terbaru seluruh bus tersedia pada Grafana Geomap, termasuk posisi bus parkir.

## Comments

- Implementasi dan tes unit selesai; tes integrasi Compose ditambahkan untuk master data, raw MongoDB, posisi MySQL, dan dashboard Grafana.
- Tes integrasi belum dapat dijalankan di lingkungan kerja ini karena Docker tidak tersedia.
