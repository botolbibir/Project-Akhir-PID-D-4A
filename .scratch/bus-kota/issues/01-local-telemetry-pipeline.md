# 01: Menjalankan pipeline telemetri lokal

**What to build:** Sebagai operator demo, jalankan sampel telemetri bus melalui stack lokal wajib dan amati raw serta agregat real-time, sehingga tersedia satu jalur end-to-end dasar yang dapat diverifikasi sebelum model armada lengkap ditambahkan.

**Blocked by:** None (can start immediately).

**Status:** resolved

- [x] Docker Compose menjalankan MQTT, bridge MQTT-Kafka, Kafka, Spark Structured Streaming, dan MongoDB tanpa layanan cloud berbayar.
- [x] Sebuah publisher sampel menghasilkan envelope telemetri yang memenuhi field wajib dan dapat melewati MQTT → Kafka → Spark.
- [x] Pesan stream tersimpan sebagai raw di MongoDB tanpa mengubah payload sumber.
- [x] Spark menghasilkan agregat windowed 1 menit dan 15 menit untuk rata-rata kecepatan serta jumlah bus bergerak/berhenti.
- [x] README memberi langkah minimum untuk menjalankan dan memverifikasi jalur sampel ini.
