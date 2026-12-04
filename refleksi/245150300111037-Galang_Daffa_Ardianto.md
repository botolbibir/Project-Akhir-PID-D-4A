# Refleksi Individu — Galang Daffa Ardianto (245150300111037)

**Kelompok:** PID-D-4A  
**Topik:** 4A — Fleet Telematics (Bus Kota)

## Kontribusi Komponen
- Pengembangan simulator armada 25 bus (`R01`: 9, `R02`: 8, `R03`: 8) pada geometri jalan OpenStreetMap Bandung (`app/fleet_simulator.py`, `app/publisher.py`, `app/telemetry.py`, `data/bandung_osm_routes.geojson`, `data/OSM-SOURCE.md`), termasuk pengaturan jadwal WIB 05.00–22.00, faktor jam sibuk, layover terminal 5 menit, dan penyebaran armada agar tidak menumpuk di terminal.
- Implementasi jalur ingestion real-time dari broker MQTT Mosquitto ke Apache Kafka melalui bridge Python (`mosquitto/mosquitto.conf`, `app/mqtt_kafka_bridge.py`).
- Pengembangan aplikasi Spark Structured Streaming untuk konsumsi topik `bus-telemetry` serta agregasi windowed 1 dan 15 menit (`app/stream_processor.py`), disertai pengujian unit (`tests/test_fleet_simulator.py`, `tests/test_telemetry.py`).
- **Bukti Commit Git:** _[https://github.com/botolbibir/Project-Akhir-PID-D-4A/commit/e51984a]_

## Kendala yang Dihadapi
Pada awalnya mekanisme *snapping* keberangkatan ke slot global 15 menit menyebabkan beberapa bus berangkat pada slot yang sama sehingga menumpuk dalam satu konvoi dan sempat diam lama di terminal saat nilai selisih waktu bernilai negatif. Selain itu, saat logika jadwal simulator diperbarui di tengah sesi live, perubahan posisi awal bus sempat terbaca sebagai anomali `gps_jump` sebelum state `current_bus_position` disinkronkan ulang.

## Pembelajaran
Pemodelan pergerakan armada berbasis waktu deterministik ber-seed memudahkan reproduksi hasil, tetapi perilaku antrean di terminal dan sinkronisasi state awal harus diuji langsung secara visual maupun melalui query database agar pergerakan kendaraan tetap realistis dan konsisten dengan detektor anomali.
