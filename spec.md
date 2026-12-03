# Spesifikasi - Simulator Telematika Bus Kota

## Problem Statement

Tim proyek perlu membangun pipeline Pengolahan dan Integrasi Data yang dapat dijalankan ulang secara lokal untuk memantau 20 bus kota simulasi, bukan hanya menghasilkan data GPS. Tanpa definisi yang konsisten untuk koridor, perjalanan, kunjungan halte, keterlambatan, data kotor, dan grain warehouse, hasil streaming dan historis dapat saling bertentangan atau sulit diverifikasi.

Solusi harus memenuhi tugas Topik 4A: mengalirkan telemetri melalui MQTT, Kafka, dan Spark Structured Streaming; menyimpan pesan raw; membangun warehouse historis tujuh hari; mendeteksi event halte dan keluar koridor; serta menyediakan peta dan analisis rute. Sistem harus berjalan lokal dengan Docker Compose, tanpa perangkat fisik atau layanan cloud berbayar.

## Solution

Bangun simulator deterministik ber-seed untuk 20 bus pada tiga koridor simulasi Bandung yang mengikuti geometri jalan OpenStreetMap (OSM) statis. Setiap bus menerbitkan satu pesan gabungan GPS dan penghitung penumpang per detik. Jalur live MQTT -> bridge -> Kafka -> Spark menghasilkan agregat windowed, posisi terkini, dan event signature; MongoDB mempertahankan raw. Backfill dengan waktu virtual mengisi tujuh hari raw untuk diproses Airflow/Pandas ke star schema MySQL.

Satu skenario uji end-to-end lokal melalui Docker Compose menjadi seam validasi utama. Skenario menggunakan fixture/backfill terbatas dan seed tetap, lalu memverifikasi keluaran yang dapat diamati dari simulator hingga penyajian dashboard. Uji logika terfokus hanya ditambahkan untuk aturan domain murni yang sulit diverifikasi secara jelas melalui skenario integrasi.

## User Stories

1. Sebagai operator demo, saya ingin menjalankan seluruh pipeline secara lokal dengan Docker Compose, sehingga saya dapat menunjukkan sistem tanpa perangkat keras atau layanan cloud berbayar.
2. Sebagai operator demo, saya ingin mengikuti instruksi setup dari keadaan bersih, sehingga pengajar dapat mereproduksi proyek pada komputernya tanpa perbaikan manual.
3. Sebagai pengelola simulasi, saya ingin menghasilkan minimal 20 bus dengan satu perangkat telemetri logis per bus, sehingga skala minimum tugas terpenuhi.
4. Sebagai pengelola simulasi, saya ingin setiap bus menerbitkan satu pesan per detik termasuk saat parkir, sehingga laju minimum perangkat tetap teruji selama tujuh hari.
5. Sebagai pengelola simulasi, saya ingin geometri jalan berasal dari snapshot OSM Bandung dan koridor serta halte diberi ID generik, sehingga peta terlihat realistis tanpa menyatakan bahwa jaringan sintetis adalah rute resmi TMB.
6. Sebagai pengelola armada, saya ingin tiga koridor simulasi memiliki dua arah terpisah dan masing-masing delapan titik halte termasuk terminal, sehingga perjalanan pergi-pulang dapat dianalisis konsisten.
7. Sebagai pengelola armada, saya ingin 20 bus tetap ditugaskan ke satu koridor dengan pembagian 7/7/6, sehingga metrik per koridor dapat dibandingkan tanpa perpindahan penugasan yang tidak tercatat.
8. Sebagai pengelola jadwal, saya ingin master data MySQL menyimpan koridor, polyline, halte, urutan, arah, jadwal, bus, dan ambang, sehingga pemrosesan menggunakan satu acuan operasional.
9. Sebagai pengelola simulasi, saya ingin layanan berjadwal setiap hari pukul 05.00-22.00 WIB dengan headway 15 menit per arah, sehingga jadwal kedatangan dapat dibandingkan dengan timestamp event.
10. Sebagai pengelola simulasi, saya ingin waktu rencana antarhalte dihitung dari jarak pada kecepatan 20 km/jam dan dwell rencana 30 detik, sehingga waktu kedatangan terjadwal dapat direproduksi.
11. Sebagai pengelola simulasi, saya ingin kecepatan aktual dipengaruhi jam sibuk, faktor koridor, dan noise ber-seed serta dibatasi pada 0-60 km/jam, sehingga keterlambatan bervariasi tetapi hasil dapat diulang.
12. Sebagai pengelola armada, saya ingin bus menyelesaikan perjalanan aktif setelah layanan tutup, menunggu lima menit di terminal sebelum berbalik, dan membawa keterlambatan ke perjalanan berikutnya, sehingga simulasi tidak memindahkan bus secara tidak realistis.
13. Sebagai pengelola simulasi, saya ingin dwell aktual dipengaruhi jumlah penumpang naik/turun dengan batas maksimum 90 detik, sehingga aktivitas halte memengaruhi waktu operasi secara terukur.
14. Sebagai pengelola simulator, saya ingin satu pesan memiliki envelope wajib `device_id`, `device_type`, `vehicle_id`, `timestamp`, dan `data`, serta `message_id`, `route_id`, `direction_id`, dan `trip_id`, sehingga data dapat dideduplikasi dan dikaitkan dengan perjalanan tanpa lookup ambigu.
15. Sebagai analis, saya ingin payload membawa koordinat, kecepatan, heading, delta penumpang naik/turun, dan okupansi, sehingga keadaan bus dan perubahan muatan dapat dianalisis bersama.
16. Sebagai pengelola simulator, saya ingin timestamp pesan disimpan sebagai UTC dan jadwal memakai `Asia/Jakarta`, sehingga perbandingan waktu tetap benar dan tidak ambigu.
17. Sebagai pengelola okupansi, saya ingin delta naik/turun dikirim satu kali per kunjungan halte dan okupansi setelah perubahan dijaga pada 0-80, sehingga duplikasi sampel tidak menggandakan penumpang dan kapasitas bus tidak terlampaui.
18. Sebagai operator streaming, saya ingin pesan simulator diteruskan melalui MQTT, bridge Kafka, dan Spark Structured Streaming, sehingga jalur wajib real-time dapat ditunjukkan secara langsung.
19. Sebagai analis real-time, saya ingin Spark menghasilkan agregat windowed satu dan 15 menit untuk kecepatan rata-rata serta jumlah bus bergerak/berhenti, sehingga perubahan operasi dapat dipantau pada dua skala waktu.
20. Sebagai auditor data, saya ingin setiap pesan asli dari jalur live dan backfill disimpan di MongoDB tanpa mengubah payload, sehingga raw dapat diaudit dan diproses ulang.
21. Sebagai operator stream, saya ingin posisi bus valid terbaru tersedia untuk peta langsung, sehingga bus yang aktif maupun parkir dapat ditemukan tanpa memuat seluruh riwayat GPS ke warehouse.
22. Sebagai pengelola halte, saya ingin kedatangan dan keberangkatan ditentukan oleh transisi dua sampel berurutan pada geofence beradius 50 meter, sehingga jitter satu sampel tidak membuat kunjungan palsu.
23. Sebagai analis perjalanan, saya ingin timestamp kedatangan/keberangkatan memakai sampel pertama pada transisi yang dikonfirmasi, sehingga waktu event konsisten dengan perjalanan yang diamati.
24. Sebagai operator layanan, saya ingin satu late alert dibuat ketika bus benar-benar tiba lebih dari lima menit setelah jadwal, sehingga alert menunjukkan keterlambatan nyata tanpa mengulang alert untuk kunjungan yang sama.
25. Sebagai analis rute, saya ingin kunjungan yang belum tiba setelah jadwal plus lima menit dihitung sementara sebagai `missed`, lalu menjadi `late` jika bus akhirnya tiba, sehingga satu kunjungan memiliki satu hasil akhir yang tidak menggandakan hitungan.
26. Sebagai operator armada, saya ingin jarak bus dihitung terhadap polyline koridor yang ditugaskan, sehingga penyimpangan koridor tidak disamakan dengan GPS jump.
27. Sebagai operator armada, saya ingin alert keluar koridor dikonfirmasi setelah jarak lebih dari 200 meter selama tiga sampel dan pulih setelah jarak 150 meter atau kurang selama tiga sampel, sehingga alert tidak berkedip akibat noise posisi.
28. Sebagai pengelola kualitas data, saya ingin simulator menginjeksi GPS jump, pesan out-of-order, dan pesan duplikat pada tingkat 0,02% masing-masing dengan seed tetap, sehingga deteksi dan penanganannya dapat diulang.
29. Sebagai pengelola kualitas data, saya ingin GPS jump yang menyiratkan kecepatan di atas 80 km/jam ditandai, raw-nya dipertahankan, dan posisinya tidak mengubah posisi valid terakhir, sehingga titik tidak masuk akal tidak merusak geofence atau peta.
30. Sebagai pengelola kualitas data, saya ingin pesan out-of-order yang terlambat sampai 30 detik dapat diurutkan untuk pemrosesan event time, sedangkan pesan yang melewati batas itu tetap dilaporkan dan tidak mengubah signature live, sehingga keterlambatan jaringan dibedakan dari keterlambatan bus.
31. Sebagai pengelola kualitas data, saya ingin duplikat dengan `message_id` yang sama tetap tercatat di raw tetapi hanya diproses sekali di jalur bersih, sehingga okupansi, agregat, dan event tidak dihitung dua kali.
32. Sebagai evaluator kualitas data, saya ingin manifest injeksi yang terpisah dari payload mencatat ID dan jenis anomali, sehingga jumlah yang disisipkan dapat dibandingkan dengan hasil deteksi tanpa membocorkan label ke detektor.
33. Sebagai evaluator kualitas data, saya ingin menghitung anomali tertangkap, terlewat, dan false positive per jenis, sehingga laporan menunjukkan mutu deteksi dan bukan sekadar banyaknya data kotor.
34. Sebagai analis warehouse, saya ingin satu baris `fact_stop_visit` mewakili satu kunjungan bus-ke-halte dalam satu perjalanan, sehingga jadwal, kedatangan, keberangkatan, delay, dwell, dan hasil akhir dapat dianalisis bersama.
35. Sebagai analis warehouse, saya ingin `fact_alert` merekam late alert dan episode keluar koridor dengan identitas idempoten, sehingga event stream dan hasil historis dapat digabung tanpa duplikasi saat DAG dijalankan ulang.
36. Sebagai auditor kualitas, saya ingin ringkasan harian per jenis anomali tersedia di warehouse, sehingga laporan data quality dapat diturunkan kembali dari hasil pipeline.
37. Sebagai analis, saya ingin warehouse berbentuk star schema dengan dimensi kendaraan, rute/arah, halte, dan waktu, sehingga query historis dapat mengelompokkan metrik menurut entitas domain.
38. Sebagai pemilik pipeline, saya ingin Airflow menjalankan ETL Pandas terjadwal dari raw dan master data, sehingga backfill tujuh hari dapat divalidasi dan dimuat ulang secara terkontrol.
39. Sebagai analis rute, saya ingin peringkat tujuh hari memakai `on-time rate = kunjungan on_time / seluruh kunjungan terjadwal`, sehingga kunjungan terlewat tidak hilang dari denominator.
40. Sebagai analis rute, saya ingin arah pergi dan pulang dapat difilter terpisah sementara skor utama menggabungkan keduanya, sehingga saya dapat melihat kinerja keseluruhan maupun arah yang bermasalah.
41. Sebagai operator dashboard, saya ingin peta Grafana menampilkan posisi bus terkini dan statusnya, sehingga lokasi armada live mudah dipantau.
42. Sebagai analis, saya ingin panel historis Grafana menampilkan on-time rate, keterlambatan, alert, kualitas data, dan tren okupansi tujuh hari, sehingga kinerja operasi dapat dibandingkan tanpa memutar ulang seluruh titik GPS.
43. Sebagai pengelola proyek, saya ingin backfill tujuh hari berjumlah sekitar 12.096.000 pesan dasar dapat dimuat sebagai data historis batch, sehingga syarat sejarah terpenuhi tanpa memaksa replay seluruh volume melalui broker live.
44. Sebagai pengelola proyek, saya ingin backfill dan stream memakai aturan signature serta kontrak warehouse yang sama, sehingga hasil batch dan real-time tidak berbeda secara semantik.
45. Sebagai anggota kelompok, saya ingin setiap anggota memiliki komponen dan bukti commit yang dapat dijelaskan, sehingga kontribusi individu dapat diverifikasi.
46. Sebagai penyusun laporan, saya ingin mencatat arsitektur, skema pesan, star schema, hasil signature, ringkasan jumlah anomali disisipkan/tertangkap, tiga temuan berbasis data, dan penggunaan AI, sehingga laporan memenuhi ketentuan tugas.
47. Sebagai penyaji, saya ingin demo alur dari simulator ke dashboard tidak lebih dari lima menit dan memiliki video cadangan, sehingga hasil dapat dinilai meskipun demo langsung gagal.
48. Sebagai anggota kelompok, saya ingin refleksi individu menjelaskan kontribusi, kendala, dan pembelajaran, sehingga setiap anggota memenuhi deliverable masing-masing.
49. Sebagai pengelola kredensial, saya ingin konfigurasi memakai contoh environment tanpa menyertakan password pribadi atau volume database, sehingga artefak yang dikumpulkan aman dibagikan dan dapat dijalankan ulang.

## Implementation Decisions

- **Wilayah dan geometri**: Bandung; snapshot OSM statis dengan atribusi dan pemenuhan ODbL. Koridor, halte, jadwal, dan ID (`R01`-`R03`) dibuat untuk simulasi dan tidak dinyatakan sebagai rute resmi TMB.
- **Jaringan dan armada**: tiga koridor, dua arah per koridor, delapan halte per arah; 20 bus tetap pada koridor yang ditugaskan dengan pembagian 7/7/6.
- **Waktu layanan**: jadwal WIB 05.00-22.00 setiap hari, headway 15 menit per arah, waktu rencana 20 km/jam dan dwell rencana 30 detik; jadwal event disimpan dengan zona waktu yang jelas, pesan menggunakan UTC. Trip aktif diselesaikan setelah jam layanan, bus kemudian parkir dan terus mengirim posisi 1 Hz.
- **Perilaku kendaraan**: layover terminal lima menit; perjalanan berikutnya menunggu penyelesaian trip aktual. Kecepatan memakai pengali jam sibuk 0,65 (07.00-09.00 dan 16.00-19.00), faktor koridor 0,85/0,95/1,00 dan noise seeded 0,90-1,10, lalu dibatasi 0-60 km/jam. Dwell aktual adalah `min(90, 10 + 2 * (passengers_in + passengers_out))` detik.
- **Kontrak telemetri**: satu perangkat logis per bus, satu pesan gabungan per detik. Envelope memuat `message_id`, `device_id`, `device_type`, `vehicle_id`, `route_id`, `direction_id`, `trip_id`, `timestamp`, dan `data`; payload berisi koordinat, kecepatan, heading, delta penumpang, dan okupansi. `trip_id` adalah satu perjalanan satu arah.
- **Counter penumpang**: delta naik/turun dipancarkan satu kali saat keberangkatan dari halte; okupansi merupakan jumlah setelah perubahan dan selalu 0-80. Pseudo-acak ber-seed membatasi kenaikan pada kapasitas tersisa dan penurunan pada okupansi saat itu.
- **Ingestion dan raw**: MQTT -> Kafka bridge -> Kafka -> Spark Structured Streaming; MongoDB menyimpan raw dari stream dan backfill. Penyimpanan raw mempertahankan payload dan ID; data bersih diproses terpisah.
- **Urutan event**: reorder pesan dalam toleransi 30 detik untuk signature stream. Pesan yang melampaui toleransi tetap dilaporkan, tidak mengubah signature live, dan dapat diperiksa ulang oleh ETL historis jika valid. Waktu penerimaan perlu tersedia sebagai metadata di luar timestamp event agar deteksi out-of-order dapat dievaluasi.
- **Data quality**: tiga injeksi ber-seed dan berfrekuensi 0,02% per jenis: GPS jump 300-500 meter dalam satu detik, pesan ditahan 1-15 detik dengan timestamp event asli, serta duplikat identik dengan ID sama. Untuk hitungan kategori data kotor tugas, GPS jump dihitung sebagai nilai di luar rentang fisik karena kecepatan implisitnya melebihi rentang normal bus. GPS jump ditandai pada kecepatan implisit di atas 80 km/jam; duplikat diproses satu kali. Manifest terpisah digunakan untuk evaluasi disisipkan/tertangkap/terlewat/false positive.
- **Signature halte**: geofence 50 meter; dua sampel berurutan untuk mengonfirmasi masuk dan keluar; timestamp event menggunakan sampel pertama transisi. Late alert satu kali per kunjungan hanya saat kedatangan teramati lebih dari lima menit terlambat. `missed` setelah jadwal +5 menit adalah sementara; jika akhirnya tiba, hasil akhir menjadi `late`.
- **Signature koridor**: jarak diukur ke polyline koridor. Alert setelah lebih dari 200 meter selama tiga sampel; pemulihan setelah 150 meter atau kurang selama tiga sampel.
- **Penyimpanan dan analitik**: MySQL terpisah untuk master (`fleet_master`) dan warehouse (`fleet_warehouse`). Star schema mencakup `fact_stop_visit`, `fact_alert`, `fact_data_quality_daily`, serta dimensi kendaraan, rute/arah, halte, dan waktu. Posisi terkini dilayani terpisah untuk peta. Penulisan event batch/live idempoten.
- **Backfill**: tujuh hari dengan waktu virtual dan seed tetap (~12,1 juta pesan dasar) ditulis ke MongoDB dan diproses Airflow/Pandas. Jalur MQTT/Kafka/Spark digunakan untuk stream live dan demo, bukan untuk replay seluruh backfill.
- **Dashboard**: Grafana Geomap untuk posisi saat ini dan panel historis tujuh hari; tidak ada replay peta GPS mentah.
- **Peringkat rute**: seluruh kunjungan terjadwal menjadi denominator; hanya hasil `on_time` yang menjadi numerator. On-time rate tertinggi adalah rute terbaik dan terendah rute terburuk. Tie-break: rata-rata delay nonnegatif pada kedatangan teramati, lalu jumlah `missed` lebih sedikit. Arah pergi/pulang digabung untuk skor utama dan tetap dapat difilter.
- **Kredensial dan data sumber**: kredensial pribadi serta volume database tidak dikumpulkan. Data BEMO resmi tidak dipakai sebelum ketentuan penggunaan/redistribusi terverifikasi; snapshot OSM diberi atribusi dan memenuhi ODbL.

## Testing Decisions

### Seam utama

Uji penerimaan utama adalah satu skenario integrasi end-to-end yang menjalankan stack lokal dengan Docker Compose dan input fixture/backfill kecil ber-seed tetap. Skenario memverifikasi perilaku eksternal di setiap batas penting:

1. Simulator menghasilkan envelope valid, laju pesan yang diharapkan, dan sampel untuk tiga jenis anomali yang label injeksinya tersedia di manifest terpisah.
2. Pesan live melalui MQTT, bridge, Kafka, dan Spark; salinan raw terlihat di MongoDB.
3. Agregat windowed satu dan 15 menit, posisi terkini, dan signature dapat dibaca dari penyimpanan penyajian.
4. Pesan duplikat tidak menggandakan hasil; GPS jump tidak mengubah posisi valid; pesan out-of-order dalam toleransi diproses sesuai event time dan sampel fixture di luar 30 detik tetap raw, dilaporkan, serta tidak mengubah signature live.
5. Airflow/ETL dapat menjalankan ulang fixture ke warehouse tanpa menggandakan fakta atau alert.
6. `fact_stop_visit`, `fact_alert`, dan ringkasan data quality berisi hasil yang cocok dengan kejadian fixture dan manifest.
7. Query historis yang dipakai dashboard menghasilkan peringkat rute dan KPI yang diharapkan; Grafana dapat membaca sumber posisi serta warehouse.

Fixture integrasi tidak perlu mengirim 12,1 juta pesan. Volume tujuh hari penuh diuji lewat backfill/replay terukur terpisah yang memverifikasi jumlah record, cakupan waktu, dan kelengkapan keluaran tanpa mengubah kontrak uji end-to-end.

### Uji aturan domain terfokus

Tambahkan uji perilaku terfokus untuk kasus batas yang penting:

- Haversine dan ambang geofence 50 meter; konfirmasi transisi setelah dua sampel; satu kunjungan tidak menghasilkan event ganda.
- Tepat lima menit terlambat versus lebih dari lima menit; `missed` sementara berubah menjadi `late` saat kedatangan berikutnya.
- Ambang keluar koridor 200 meter/3 sampel, pemulihan 150 meter/3 sampel.
- Kecepatan implisit tepat pada dan di atas 80 km/jam; posisi raw tetap tersedia dan posisi valid tidak berubah untuk sampel jump.
- Delta penumpang menjaga `occupancy` 0-80 dan tidak menurunkan okupansi di bawah nol.
- Dedup berdasarkan `message_id`; event/fakta hasil proses ulang tetap idempoten.
- Rumus on-time rate, denominator yang memasukkan kunjungan `missed`, dan tie-break peringkat.
- UTC ke WIB pada batas tanggal dan jam layanan.

### Kualitas tes dan prior art

Tes memeriksa keluaran yang terlihat oleh konsumen, bukan detail kelas, fungsi privat, atau susunan internal modul. Skenario end-to-end adalah seam tertinggi yang dipilih; uji aturan murni hanya dipakai untuk ambang dan edge case yang lebih mudah dipahami secara terisolasi.

Belum ada kode aplikasi atau suite tes dalam direktori proyek bus kota, sehingga belum ada prior art test yang bisa digunakan ulang. Repositori pelatihan yang menaungi workspace ini bukan implementasi pipeline bus. Rancangan tes di atas menjadi prioritas awal ketika implementasi dimulai.

## Out of Scope

- Integrasi dengan perangkat bus fisik, feed GPS operator, atau sumber live TMB.
- Mengklaim koridor, halte, jadwal, dan koordinat simulasi sebagai layanan resmi Trans Metro Bandung.
- Penggunaan data endpoint BEMO atau koordinat halte resmi sebelum ketentuan penggunaan dan redistribusi diverifikasi.
- Penggunaan dataset Open Data Kota Bandung sebelum lisensi dataset spesifik dan izin pemanfaatannya untuk proyek kelompok diverifikasi.
- Layanan cloud berbayar, penyimpanan raw di luar stack yang ditetapkan, dan kredensial pribadi di artefak proyek.
- Replay lintasan GPS historis di peta dashboard.
- Pemrosesan seluruh backfill tujuh hari melalui MQTT/Kafka/Spark; jalur tersebut untuk live/demo, sedangkan sejarah diproses batch.
- Machine learning sebagai syarat signature; aturan ambang/statistik cukup, ML hanya bonus bila disetujui.
- Perubahan atau implementasi source code pada tahap penulisan spesifikasi ini.

## Further Notes

- Deliverable proyek akhir mencakup Docker Compose, README run-from-scratch, laporan, slide PDF, demo langsung beserta video cadangan maksimal lima menit, refleksi per anggota, dan source. Laporan menyertakan diagram arsitektur, skema pesan/star schema, hasil data quality, signature, tiga temuan berbasis data, dan pengungkapan penggunaan AI.
- Kelompok terdiri dari 3-4 orang; rancangan pembagian peran yang telah disepakati memakai empat peran. Nama anggota belum dimasukkan.
- OSM adalah data turunan berlisensi ODbL; simpan informasi sumber/tanggal snapshot, tampilkan atribusi, dan penuhi ketentuan lisensi untuk hasil turunan.
- Ketentuan umum portal Open Data Kota Bandung yang ditinjau membatasi penggunaan default pada penggunaan non-komersial pribadi dan melarang penggunaan data tanpa hak yang sah. Jangan mengambil atau memasukkan dataset portal ke proyek sebelum lisensi dataset spesifik dan izin untuk penggunaan kelompok ini dipastikan. Lihat [Ketentuan Penggunaan Open Data Kota Bandung](https://opendata.bandung.go.id/ketentuan-penggunaan).
- Semantik kunjungan terjadwal pada batas akhir jendela backfill tujuh hari perlu ditangani konsisten: KPI hanya mencakup jadwal dalam jendela analisis, sementara kunjungan terakhir harus diberi waktu cukup untuk memperoleh status akhir.
- Issue tracker dan pemetaan label triage belum dikonfigurasi untuk direktori proyek. Spesifikasi ini disimpan lokal sebagai dokumen; publikasi sebagai issue dan penerapan label `ready-for-agent` memerlukan `/setup-matt-pocock-skills` terlebih dahulu.
