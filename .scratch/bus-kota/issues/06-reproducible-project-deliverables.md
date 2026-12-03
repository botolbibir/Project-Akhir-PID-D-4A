# 06: Menyiapkan rilis proyek yang dapat direproduksi

**What to build:** Sebagai pengajar atau penilai, jalankan sistem dari keadaan bersih dan tinjau bukti desain, hasil, serta kontribusi tim, sehingga proyek dapat didemokan dan dinilai sesuai semua deliverable.

**Blocked by:** 01: Menjalankan pipeline telemetri lokal; 02: Menampilkan armada bus simulasi pada peta; 03: Menangani dan mengukur data telemetri kotor; 04: Merekam kunjungan halte dan event keluar koridor; 05: Menghasilkan analitik rute historis tujuh hari.

**Status:** in-progress

- [ ] `docker compose up` menjalankan sistem dari setup bersih berdasarkan instruksi README tanpa perbaikan manual dan tanpa layanan cloud berbayar.
- [x] `.env.example` menjelaskan konfigurasi yang diperlukan; kredensial pribadi, volume database, dan virtual environment tidak disertakan dalam deliverable.
- [x] Laporan menjelaskan arsitektur, skema pesan, star schema, injected-versus-caught beserta data quality, hasil signature, minimal tiga temuan berbasis data, serta penggunaan AI.
- [ ] Slide dan demo penuh tersedia; demo video atau tautannya berdurasi maksimal lima menit sebagai cadangan demo langsung.
- [ ] Satu refleksi per anggota menjelaskan kontribusi, kendala, dan pembelajaran; setiap anggota memiliki bukti komponen pada riwayat commit dan dapat menjelaskannya.
- [x] Data OSM memiliki atribusi, tanggal/cakupan snapshot, dan pemberitahuan pemenuhan ODbL; tidak ada klaim bahwa koridor sintetis adalah layanan resmi TMB.

## Comments

- Deliverable tertulis yang sudah siap: `LAPORAN.md`, `docs/SLIDES.md` (siap ekspor PDF), `docs/DEMO.md` (panduan demo ≤ 5 menit), `docs/REFLEKSI.md` (template + refleksi Samuel), `.env.example` berdokumentasi, `.gitignore`, dan `README.md`.
- Sisa aksi sebelum `resolved`:
  1. Buka ulang workspace di folder `PID-D-4A` (karena folder lama `bus-kota` telah diganti nama), lalu jalankan `python3 -m unittest discover -s tests -v` dan verifikasi clean-start `docker compose down -v && docker compose up --build -d`.
  2. Ekspor `docs/SLIDES.md` ke PDF dan rekam video demo cadangan ≤ 5 menit lalu isi tautannya di `docs/DEMO.md`.
  3. Lengkapi refleksi anggota tim lain di `docs/REFLEKSI.md` dan lakukan commit Git per anggota.
