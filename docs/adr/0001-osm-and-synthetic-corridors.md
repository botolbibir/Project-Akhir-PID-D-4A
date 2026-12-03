# Geometri OSM dan operasi koridor sintetis

Kami menggunakan snapshot statis OpenStreetMap sebagai dasar geometri jalan, lalu membuat koridor, halte, arah, dan jadwal simulasi dengan ID generik. Sumber resmi Bandung yang ditemukan memberi daftar koridor dan koordinat halte melalui endpoint, tetapi tidak menyediakan polyline yang dapat diunduh dan ketentuan penggunaan/redistribusi datanya belum terverifikasi. Pilihan ini mengutamakan operasi lokal yang dapat direproduksi dan lisensi yang dapat diatribusikan daripada mengklaim bahwa data simulasi adalah rute resmi TMB; snapshot OSM harus diberi atribusi dan mematuhi ODbL.

Snapshot lokal bertanggal `2026-11-27T06:39:52Z` mencakup bbox `-6.96,107.57,-6.87,107.67` (selatan, barat, utara, timur). Tiga garis koridor sintetis dipilih sebagai lintasan jalan terpendek pada jaringan OSM yang diekstrak; halte delapan titik per arah ditempatkan sepanjang geometri tersebut. Atribusi, endpoint, cakupan, tanggal snapshot, dan pemberitahuan ODbL dicatat di [`data/OSM-SOURCE.md`](../../data/OSM-SOURCE.md).

Referensi: [OpenStreetMap licence](https://www.openstreetmap.org/copyright), [daftar koridor operator](https://uptangkutan-bandung.id/news/trans-metro-bandung), [endpoint rute/halte BEMO](https://bemo.uptangkutan-bandung.id/api/mobile/v1/route_get_halte) (ditinjau, tidak digunakan sebagai data proyek).
