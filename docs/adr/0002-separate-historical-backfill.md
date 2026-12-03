# Backfill historis dipisahkan dari stream live

Data tujuh hari pada 20 bus dan satu pesan per detik berjumlah sekitar 12,1 juta pesan dasar. Untuk menjaga demo lokal tetap praktis, simulator membuat sejarah dengan waktu virtual dan memuat pesan raw ke MongoDB untuk diproses Airflow/Pandas; MQTT, Kafka, dan Spark tetap menangani stream langsung. Batch dan stream memakai aturan signature serta kontrak warehouse yang sama, dan menulis event dengan ID idempoten, sehingga sejarah tidak perlu diputar ulang seluruhnya melalui broker untuk membuktikan perilaku real-time.
