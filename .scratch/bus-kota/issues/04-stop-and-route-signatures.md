# 04: Merekam kunjungan halte dan event keluar koridor

**What to build:** Sebagai operator layanan, lihat event kedatangan/keberangkatan, keterlambatan, serta keluar koridor yang diturunkan dari posisi bus valid dan tersimpan sebagai fakta idempoten, sehingga signature operasional dapat digunakan live maupun untuk analisis.

**Blocked by:** 02: Menampilkan armada bus simulasi pada peta; 03: Menangani dan mengukur data telemetri kotor.

**Status:** resolved

- [x] Geofence 50 m mengonfirmasi masuk dan keluar halte setelah dua sampel berurutan; timestamp event menggunakan sampel pertama transisi dan satu kunjungan tidak menghasilkan event ganda.
- [x] Late alert dibuat sekali per kunjungan hanya saat bus benar-benar tiba lebih dari lima menit setelah jadwal; keterlambatan tepat lima menit bukan alert.
- [x] Kunjungan yang belum tiba setelah jadwal +5 menit menjadi `missed` sementara dan dihitung tidak tepat waktu; jika akhirnya tiba, hasil akhir berubah menjadi `late` dan late alert dibuat pada saat kedatangan.
- [x] Jarak posisi valid terhadap polyline koridor yang ditugaskan memicu alert setelah >200 m selama tiga sampel; alert pulih setelah ≤150 m selama tiga sampel.
- [x] Signature dinonaktifkan ketika bus parkir di luar layanan dan diaktifkan kembali saat bus menjalankan perjalanan.
- [x] Hasil kunjungan dan alert tercatat di fakta warehouse dengan ID idempoten; event yang sama dari stream atau pemrosesan ulang tidak membuat baris duplikat.

## Comments

- Tes unit signature mencakup ambang geofence/keterlambatan/koridor, konfirmasi dua/tiga sampel, state serialisasi, serta transisi `missed` ke `late`.
- Tes integrasi Compose untuk persistensi MySQL idempoten dan panel Grafana ditambahkan; belum dapat dijalankan karena Docker tidak tersedia.
