# DDBMS E-Commerce — Aplikasi Web Database Terdistribusi (3 Shard)

Proyek akhir mata kuliah **Komputasi Distribusi Paralel / Sistem Basis Data Terdistribusi** dengan domain **E-Commerce** menggunakan **Node.js (Express + pg)** dan **3 node PostgreSQL** yang dijalankan via **Docker Compose**.

## Fitur Utama

1. **3 Shard PostgreSQL (Docker Compose):** `shard1` (port 5433), `shard2` (port 5434), `shard3` (port 5435) dengan `max_prepared_transactions=100` aktif untuk 2PC.
2. **Strategi Fragmentasi & Alokasi:**
   - `customers` & `accounts`: Horizontal Sharding menggunakan Hash MD5 (`h32(id) % SHARD_COUNT`).
   - `orders`: Co-located dengan `customers` pada shard yang sama agar `JOIN` ke `products` berjalan lokal.
   - `products`: Full Replication ke semua shard (baca dengan *failover* otomatis, tulis secara atomik dengan 2PC).
3. **Pola Query Terdistribusi:**
   - Single-shard: `GET /customers/:id` dan `GET /customers/:id/orders`
   - Scatter-gather: `GET /customers` dan `GET /stats`
   - Agregasi lintas shard (Map-Reduce): `GET /total-balance` dan `GET /analytics/summary`
4. **Transaksi Lintas Shard (2PC):** `POST /transfer` menggunakan `PREPARE TRANSACTION`, `COMMIT PREPARED`, dan `ROLLBACK PREPARED` (mendukung simulasi *in-doubt* dengan `COMMIT_DELAY`).
5. **Mode Konfigurasi 1, 2, dan 3 Shard:** Cukup atur variabel `SHARD_COUNT=1`, `SHARD_COUNT=2`, atau `SHARD_COUNT=3` untuk kebutuhan benchmark `autocannon`.

## Prasyarat

- Docker & Docker Compose terbaru
- Node.js 18 atau lebih baru

## Cara Menjalankan (3 Shard Default)

```bash
# 1. Masuk ke folder proyek dan install dependensi
npm install

# 2. Jalankan 3 container PostgreSQL
docker compose up -d
docker compose ps

# 3. Verifikasi parameter 2PC aktif
docker compose exec shard1 psql -U postgres -d shop -c "SHOW max_prepared_transactions;"

# 4. Jalankan server web (default 3 shard di port 3000)
node server.js

# 5. Di terminal baru, isi data awal (100 pelanggan, 5 produk, 30 pesanan)
node seed.js
```

Buka dashboard web di **http://localhost:3000**.

## Pengujian Kegagalan Node (CAP/PACELC)

```bash
# Matikan shard2
docker compose stop shard2

# Uji endpoint saat shard2 mati:
curl http://localhost:3000/products        # Tetap jalan (failover -> AP)
curl http://localhost:3000/customers       # Parsial dari shard hidup (AP)
curl http://localhost:3000/customers/7     # Sukses jika di shard1/3, gagal jika di shard2
curl -X POST http://localhost:3000/transfer -H "Content-Type: application/json" -d '{"from":1,"to":2,"amount":100}'

# Nyalakan kembali shard2
docker compose start shard2
```

## Simulasi 2PC In-Doubt (Coordinator Crash)

```bash
# Linux / macOS:
COMMIT_DELAY=15000 node server.js

# Windows PowerShell:
$env:COMMIT_DELAY=15000; node server.js
```

Kirim transfer lintas shard ke `POST /transfer`, lalu tekan `Ctrl+C` dalam 15 detik. Cek transaksi menggantung di shard:

```bash
docker compose exec shard1 psql -U postgres -d shop -c "SELECT gid, prepared FROM pg_prepared_xacts;"
```

## Benchmark Autocannon (1 vs 2 vs 3 Shard)

Setiap kali mengganti jumlah shard (`SHARD_COUNT=1`, `2`, atau `3`), reset database terlebih dahulu agar distribusi data bersih sesuai jumlah shard:

```bash
# Reset volume & jalankan ulang Docker
docker compose down -v && docker compose up -d

# Contoh untuk 1 shard (Windows PowerShell: $env:SHARD_COUNT=1; node server.js)
SHARD_COUNT=1 node server.js

# Di terminal lain, seed ulang lalu jalankan 3 skenario autocannon:
node seed.js
npx autocannon -c 20 -d 15 http://localhost:3000/customers/7
npx autocannon -c 20 -d 15 http://localhost:3000/customers
npx autocannon -c 20 -d 15 http://localhost:3000/products
```

Ulangi langkah yang sama untuk `SHARD_COUNT=2` dan `SHARD_COUNT=3`, lalu catat **requests/sec**, **latensi rata-rata**, dan **latensi p99**.
