# Armada Bus Kota

Konteks ini mencakup operasi bus kota pada koridor dan halte terjadwal, serta interpretasi data perjalanan dan event operasionalnya.

## Operasi layanan

**Bus**:
Kendaraan yang menjalankan perjalanan terjadwal pada satu koridor layanan.
_Avoid_: Unit, armada (untuk satu kendaraan)

**Perangkat telemetri**:
Perangkat logis pada bus yang mengirim posisi kendaraan dan perubahan jumlah penumpang.
_Avoid_: GPS saja, sensor bus (jika yang dimaksud mencakup seluruh payload telemetri)

**Koridor**:
Lintasan layanan tetap yang menghubungkan halte-halte dalam urutan tertentu.
_Avoid_: Rute, jika yang dimaksud adalah satu perjalanan tertentu

**Arah**:
Orientasi perjalanan pada koridor, dari satu terminal ke terminal lainnya.
_Avoid_: Jalur, tujuan

**Perjalanan**:
Satu lintasan bus satu arah dari terminal awal ke terminal akhir pada koridor.
_Avoid_: Trip pulang-pergi, shift

**Halte**:
Titik layanan tempat bus berhenti untuk menaikkan atau menurunkan penumpang.
_Avoid_: Lokasi, titik GPS

**Terminal**:
Halte di ujung koridor tempat bus mengakhiri satu arah perjalanan sebelum berbalik arah.
_Avoid_: Depot (kecuali lokasi penyimpanan armada yang memang dimaksud)

**Jadwal layanan**:
Waktu rencana keberangkatan dan kedatangan bus pada koridor dan halte.
_Avoid_: Jadwal (tanpa konteks layanan)

**Geofence halte**:
Batas kedekatan di sekitar halte yang digunakan untuk membedakan kunjungan bus dari sekadar melintas.
_Avoid_: Zona (tanpa menyebut halte)

**Kunjungan halte**:
Kejadian satu bus melayani satu halte dalam satu perjalanan, dari kedatangan sampai keberangkatan.
_Avoid_: Peristiwa halte (jika yang dimaksud satu kunjungan lengkap)

**Waktu berhenti**:
Durasi bus berada di halte di antara kedatangan dan keberangkatan.
_Avoid_: Layover (untuk waktu berhenti pada halte biasa)

**Layover terminal**:
Waktu tunggu bus di terminal setelah menyelesaikan satu arah perjalanan sebelum memulai arah berikutnya.
_Avoid_: Waktu berhenti halte

**Okupansi**:
Jumlah penumpang yang berada di dalam bus pada suatu saat.
_Avoid_: Penumpang naik, jumlah penumpang kumulatif

## Event dan kinerja

**Kedatangan**:
Transisi bus memasuki geofence halte ketika sedang melayani perjalanan.
_Avoid_: Lewat halte

**Keberangkatan**:
Transisi bus meninggalkan geofence setelah kunjungan halte dimulai.
_Avoid_: Awal perjalanan (kecuali bus benar-benar memulai perjalanan dari terminal)

**Tepat waktu**:
Kunjungan dengan kedatangan aktual tidak lebih dari lima menit setelah waktu kedatangan terjadwal.
_Avoid_: Sesuai jadwal (tanpa ambang yang dinyatakan)

**Terlambat**:
Kunjungan dengan kedatangan aktual lebih dari lima menit setelah jadwal.
_Avoid_: Delay, telat (dalam nama status atau metrik)

**Terlewat**:
Kunjungan terjadwal yang belum memiliki kedatangan aktual ketika batas toleransi lima menit terlampaui; jika bus kemudian tiba, hasil akhirnya menjadi terlambat.
_Avoid_: Terlambat (bila bus belum benar-benar tiba)

**Keluar koridor**:
Kondisi bus berada di luar jarak toleransi terhadap polyline koridor yang ditugaskan.
_Avoid_: Keluar rute (jika koridor tetap yang dimaksud)

**Event signature**:
Kejadian operasional khas yang diturunkan dari telemetri, seperti kedatangan terlambat atau bus keluar koridor.
_Avoid_: Alert umum (bila yang dimaksud aturan domain khas)

## Kualitas telemetri

**GPS jump**:
Perubahan koordinat yang menyiratkan perpindahan fisik tidak wajar di antara sampel berurutan.
_Avoid_: Keluar koridor (kondisi operasional yang berbeda)

**Pesan out-of-order**:
Pesan yang tiba setelah pesan dengan timestamp event yang lebih baru untuk bus yang sama.
_Avoid_: Pesan terlambat (jika yang dimaksud keterlambatan bus terhadap jadwal)

**Pesan duplikat**:
Kedatangan ulang pesan yang memiliki identitas pesan yang sama dengan pesan yang sudah diterima.
_Avoid_: Pengukuran berulang (jika identitas pesannya berbeda)
