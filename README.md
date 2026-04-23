# payment-service

Menyimpan pembayaran, percobaan, refund, dan daftar tinjauan, serta menjalankan state machine-nya.

Repository ini adalah bagian dari Payment Orchestration Gateway dan dipasang sebagai submodule di [payment-platform](https://github.com/shoelfikar/payment-platform), yang memuat cara menjalankan seluruh sistem.

> Service ini sedang dibangun. `CreatePayment`, `GetPayment`, dan `GetCheckout` untuk halaman bayar sudah melayani QRIS, virtual account, OVO, DANA, dan ShopeePay. `AdminListPayments` dan `AdminGetPayment` melayani dashboard. Webhook sudah bisa melunasi pembayaran. Hasil create yang tidak diketahui dicari ke provider. Pembayaran yang ditinggalkan ditutup. `CreateRefund` mengembalikan uang penuh atau sebagian. Refund yang hasilnya tidak diketahui belum diselesaikan sendiri.

Server gRPC memakai mTLS dan hanya menerima `gateway-service`. `TLS_DIR` harus menunjuk ke folder berisi `tls.crt`, `tls.key`, dan `ca.crt`.

Service ini memanggil `provider-service` lewat gRPC. Service ini membaca topik Kafka `provider.events.v1` dan mengirim `payment.events.v1`. Alamat Kafka ada di `KAFKA_BROKERS`.

Event webhook hanya menunjuk percobaan yang perlu diperiksa. Status dan jumlahnya diambil dari API provider sebelum pembayaran dinyatakan lunas.

`DATABASE_URL` harus menunjuk ke database `payment_payment` dengan user bernama sama. Saat mulai, service menjalankan berkas baru di `migrations/`. Database dan user-nya dibuat oleh `make databases` di payment-platform.

Jika respons create hilang, percobaan dicari lewat `reference_id` pada detik ke-1, 2, 4, 8, dan 10. Kode yang ditemukan dipakai tanpa create kedua. Pencarian QRIS di Midtrans tidak memuat kodenya, jadi create yang sama dikirim ulang satu kali dengan kunci yang sama selama umurnya di bawah 5 menit. Jika kodenya tetap tidak didapat, service membuat percobaan baru. Jika tidak ditemukan atau pencariannya error, service membuat percobaan baru, dan percobaan lama tetap dicari karena masih bisa dibayar. QRIS di DOKU hanya bisa dicari dengan ID transaksi dari DOKU. Jika respons create hilang, ID itu tidak diketahui, sehingga pencarian gagal dan service membuat percobaan baru setelah `REPLACE_AFTER`. Pencarian berkala juga mengirim ID transaksi yang sudah diberikan provider.

Percobaan yang belum dibayar atau hasilnya belum diketahui diperiksa ke provider setiap menit sampai kedaluwarsa, setiap jam sampai 24 jam sesudahnya, lalu setiap hari. Karena itu webhook yang hilang tidak menghilangkan pembayaran. Pembayaran menjadi `EXPIRED` setelah waktunya habis dan tidak ada lagi percobaan yang ditunggu. Uang yang datang sesudahnya tetap melunasinya.

`PAYMENT_TTL`, `OVO_LOCK`, `MAX_ATTEMPTS`, dan `REPLACE_AFTER` mengatur batas pembayaran. Nilai awalnya 24 jam, 17 menit, 5 percobaan, dan 10 detik. `REPLACE_AFTER` adalah lama hasil boleh tidak diketahui sebelum percobaan baru dibuat.

`CHECKOUT_URL` adalah awal alamat halaman bayar, sama dengan milik `gateway-service`, dan service tidak mulai tanpa nilainya. DANA dan ShopeePay mengirim pelanggan kembali ke `<CHECKOUT_URL><token>/kembali`. Kembalinya pelanggan tidak mengubah status, karena alamat itu bisa dibuka siapa saja yang punya tautannya.

Percobaan OVO mengunci pembayaran selama `OVO_LOCK`, karena permintaannya mungkin sudah muncul di ponsel pelanggan walaupun jawaban provider hilang. Selama itu percobaan baru ditolak untuk semua metode, dan percobaan OVO yang hilang tidak diganti otomatis. Kunci dibuka lebih awal hanya jika provider menyatakan gagal atau kedaluwarsa, atau jika permintaannya pasti tidak dibuat. Pencarian yang kosong tidak membukanya. `OVO_LOCK` harus lebih lama dari masa bayar di provider, yaitu 15 menit di Xendit. Nomor ponsel pelanggan diteruskan ke provider dan tidak disimpan.

DOKU baru menjawab create OVO setelah pelanggan bertindak, atau setelah sekitar 70 detik. Karena itu jawaban ke merchant disimpan dan dikirim lebih dulu dengan percobaan `SENDING`, lalu create berjalan di latar belakang. Jika permintaannya pasti tidak terkirim, percobaan pindah ke provider berikutnya. Jika tidak ada provider lain, jawaban tadi dihapus, sehingga merchant bisa mencoba lagi dengan key yang sama. Service yang berhenti saat menunggu tidak mengirim ulang. Hasilnya dicari 110 detik setelah percobaan dibuat. Kode 68 dari DOKU tidak memastikan apa pun, jadi percobaannya tetap `UNKNOWN`, lalu `EXPIRED` 24 jam setelah kedaluwarsa.

Refund mengembalikan uang dari satu percobaan yang lunas, paling banyak sejumlah uang yang masuk di percobaan itu. Refund disimpan sebelum provider dipanggil, lalu dikirim tepat satu kali, karena Xendit mengembalikan uang lagi untuk `reference_id` yang sama. Selama satu refund belum selesai, refund lain untuk percobaan itu ditolak. ShopeePay lewat Midtrans hanya bisa dikembalikan penuh. Daftar refund di provider dibaca sebelum tiap refund baru, saat webhook refund datang, dan secara berkala. Pemeriksaan pertama berjalan 30 detik setelah refund dibuat. Jedanya berlipat dua sampai satu jam, lalu menjadi sekali sehari setelah hari pertama.

| Keadaan di daftar provider | Status refund |
|---|---|
| Ada | Mengikuti provider. Refund yang tercatat gagal tetapi ada di daftar dihitung lagi |
| Tidak ada, dan provider menolak dengan `REFUND_IN_PROGRESS` atau `INELIGIBLE_TRANSACTION` | `FAILED` setelah satu menit. Penolakan itu saja tidak cukup, karena bisa menyesatkan |
| Tidak ada, dan tidak ada penolakan | `NEEDS_REVIEW` setelah 24 jam, lalu admin memutuskan |
| Daftar gagal dibaca | Tidak berubah |

Refund yang belum selesai, termasuk `NEEDS_REVIEW`, menahan refund berikutnya. Keputusan admin tidak memindahkan uang. Admin, catatan, dan waktunya disimpan di `refund_decisions`.

Uang yang tidak melunasi pembayaran masuk ke `review_items`, satu baris per ID transaksi provider. Itu terjadi jika pembayarannya sudah lunas, termasuk saat satu `reference_id` dibayar dua kali, atau jika jumlahnya berbeda dari tagihan. Uang itu tidak pernah dikembalikan otomatis. Barisnya selesai dengan salah satu cara ini:

- Semua uang transaksi itu sudah kembali lewat refund yang berhasil. Refund sebagian belum menutupnya. Jika satu percobaan menerima beberapa transaksi, refund hanya mengembalikan transaksi pertama, sehingga baris transaksi lain tetap terbuka.
- Admin menanganinya di luar sistem dan menulis catatan. Admin, catatan, dan waktunya disimpan di baris itu. Ini ditolak selama refund untuk transaksi itu belum selesai, dan setelahnya transaksi itu tidak bisa di-refund lagi. Keduanya mengunci baris pembayaran, sehingga hanya satu yang berhasil.

`paid_at` adalah waktu bayar dari provider. Jika provider tidak menyebutkannya, isinya waktu saat pembayaran itu diketahui.

Kedaluwarsa percobaan mengikuti provider jika lebih cepat dari yang diminta. Tautan DANA dan ShopeePay di Xendit, misalnya, habis 30 menit setelah dibuat.

`OTEL_EXPORTER_OTLP_ENDPOINT` adalah alamat penerima trace, misalnya `http://jaeger:4317`. Jika kosong, trace tidak dikirim, tetapi log tetap memuat `trace_id`.

Satu pembayaran punya satu trace. Trace dari permintaan pembuatannya disimpan di `payments.traceparent`, lalu dilanjutkan oleh pencarian, webhook, dan notifikasi. Pencarian rutin punya trace sendiri, supaya trace pembayaran tidak berisi ribuan span. Keduanya bisa dicari dengan tag `payment_id`.

Uji penyimpanan memakai Postgres di container, dan dilewati jika Docker tidak ada.

```bash
make test
make lint
make vuln
docker build -t payment-service .
```
