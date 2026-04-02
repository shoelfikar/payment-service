# payment-service

Menyimpan pembayaran, percobaan, refund, dan daftar tinjauan, serta menjalankan state machine-nya.

Repository ini adalah bagian dari Payment Orchestration Gateway dan dipasang sebagai submodule di [payment-platform](https://github.com/shoelfikar/payment-platform), yang memuat cara menjalankan seluruh sistem.

> Service ini sedang dibangun. `CreatePayment` dan `GetPayment` sudah melayani QRIS. Webhook sudah bisa melunasi pembayaran. Pencarian berkala untuk hasil yang tidak diketahui dan refund belum ada.

Server gRPC memakai mTLS dan hanya menerima `gateway-service`. `TLS_DIR` harus menunjuk ke folder berisi `tls.crt`, `tls.key`, dan `ca.crt`.

Service ini memanggil `provider-service` lewat gRPC. Service ini membaca topik Kafka `provider.events.v1` dan mengirim `payment.events.v1`. Alamat Kafka ada di `KAFKA_BROKERS`.

Event webhook hanya menunjuk percobaan yang perlu diperiksa. Status dan jumlahnya diambil dari API provider sebelum pembayaran dinyatakan lunas.

`DATABASE_URL` harus menunjuk ke database `payment_payment` dengan user bernama sama. Saat mulai, service menjalankan berkas baru di `migrations/`. Database dan user-nya dibuat oleh `make databases` di payment-platform.

`PAYMENT_TTL`, `OVO_LOCK`, dan `MAX_ATTEMPTS` mengatur batas pembayaran. Nilai awalnya 24 jam, 17 menit, dan 5 percobaan.

`OTEL_EXPORTER_OTLP_ENDPOINT` adalah alamat penerima trace, misalnya `http://jaeger:4317`. Jika kosong, trace tidak dikirim, tetapi log tetap memuat `trace_id`.

Uji penyimpanan memakai Postgres di container, dan dilewati jika Docker tidak ada.

```bash
make test
make lint
make vuln
docker build -t payment-service .
```
