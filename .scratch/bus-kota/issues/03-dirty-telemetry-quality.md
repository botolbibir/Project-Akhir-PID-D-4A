# 03: Menangani dan mengukur data telemetri kotor

**What to build:** Sebagai auditor data, bedakan dan ukur GPS jump, pesan out-of-order, serta pesan duplikat sambil mempertahankan raw, sehingga kualitas hasil stream dan batch dapat diverifikasi.

**Blocked by:** 02: Menampilkan armada bus simulasi pada peta.

**Status:** resolved

- [x] Simulator ber-seed menyisipkan tiga jenis anomali dengan laju 0,02% per jenis: GPS jump 300–500 m dalam 1 detik, pesan ditahan 1–15 detik dengan timestamp event asli, dan salinan identik dengan `message_id` sama.
- [x] Manifest evaluasi terpisah mencatat ID dan jenis injeksi tanpa memasukkan label ke payload telemetri atau ke input detektor.
- [x] Semua kedatangan raw, termasuk duplikat dan sampel bermasalah, tersimpan di MongoDB.
- [x] GPS jump dengan kecepatan implisit di atas 80 km/jam ditandai dan tidak masuk jalur bersih, sehingga posisi terakhir dan konsumen signature tidak terpengaruh.
- [x] Pesan out-of-order dalam toleransi 30 detik diproses memakai event time; yang melewati toleransi tetap raw, dilaporkan, dan tidak masuk jalur bersih.
- [x] Duplikat diproses satu kali di jalur bersih; pemrosesan ulang idempoten berdasarkan identitas delivery Kafka.
- [x] Evaluasi membandingkan manifest dan deteksi untuk menghitung injeksi, tertangkap, terlewat, serta false positive per jenis; ringkasan harian tersedia di MySQL.

## Comments

- Tes unit kualitas data dan simulator lulus. Tes integrasi Compose ditambahkan, tetapi belum dapat dijalankan karena Docker tidak tersedia di lingkungan ini.
