# payment-service

Menyimpan pembayaran, percobaan, refund, dan daftar tinjauan, serta menjalankan state machine-nya.

Repository ini adalah bagian dari Payment Orchestration Gateway dan dipasang sebagai submodule di [payment-platform](https://github.com/shoelfikar/payment-platform), yang memuat cara menjalankan seluruh sistem.

> Service ini baru berisi kerangka. Yang sudah ada hanya `GET /healthz` di port 8080.

Nanti terhubung ke: gRPC ke `provider-service`, dan Kafka.

```bash
make test
make lint
make vuln
docker build -t payment-service .
```
