# Hyper Store dan Account Monitor — release terkontrol

Jalankan langkah operasional ini setelah persetujuan Owner. Kedua service Railway
existing memakai database masing-masing. Pertahankan nilai monitoring otomatis,
Kill Switch, bot token, session key, API credentials Telegram, tujuan notifikasi,
dan konfigurasi payment gateway.

## Sebelum rollout

1. Catat commit dan deployment sehat kedua service, jumlah replika, branch sumber,
   serta konfigurasi yang akan diubah. Pakai satu poller Hyper Store, termasuk saat
   pergantian deployment. Verifikasi bahwa penghentian poller lama mendahului start
   poller baru. Untuk pergantian yang bisa menjalankan dua versi sekaligus,
   koordinasikan jeda singkat dan hentikan yang lama sebelum menyalakan yang baru.
2. Ambil backup PostgreSQL pra-rilis untuk masing-masing database. Simpan salinan
   Account Monitor di lokasi terbatas karena memuat session Telegram terenkripsi.
   Simpan kunci enkripsi existing di penyimpanan rahasia terpisah. Catat titik backup,
   jumlah tabel, dan hasil validasi. ZIP v5 dan kompatibilitas restore v4 diuji lokal.
   Jika production masih memakai backup bot lama, ambil backup PostgreSQL lengkap
   dengan metode existing dan validasi hasilnya. Verifikasi dengan salinan terisolasi.
3. Catat jumlah invoice waiting/pending, order completed yang belum jelas
   delivery-nya, broadcast aktif, serta deployment dan metrik CPU/RAM sebelumnya.
   Hindari memulai broadcast selama cutover. Simpan angka dan ID internal pada
   catatan operator yang aksesnya terbatas.
4. Verifikasi perbedaan environment dan domain. Account Monitor memerlukan
   MONITOR_MINI_AUTH_ORIGIN (origin HTTPS Hyper Store, tanpa slash akhir), serta
   origin HTTPS Account Monitor dari MONITOR_ENROLL_ORIGIN atau RAILWAY_PUBLIC_DOMAIN.
   Hyper Store memakai ACCOUNT_MONITOR_ENABLED, ACCOUNT_MONITOR_URL dan
   ACCOUNT_MONITOR_API_KEY yang existing. Kunci tersebut harus cocok dengan
   MONITOR_API_KEY pada Account Monitor. Pertahankan ACCOUNT_MONITOR_MINI_APP=0
   sampai health check dan validasi transaksi selesai.

## Urutan rilis dan validasi

1. Rilis Account Monitor terlebih dahulu ke service existing. Periksa /ready,
   akses /monitor/, API bot existing, scheduler, dan notifikasi. Launch Mini App
   tetap tertutup sampai Hyper Store siap. API /v1/admin yang lama tetap tersedia.
2. Lakukan cutover Hyper Store dengan Mini App OFF. Startup menambah kolom delivery
   dan tabel administratif secara aditif. Cek readiness, error migrasi, hitungan order,
   konfigurasi, urutan sequence, produk, dan hak admin. Periksa bahwa status
   ambiguous lama masuk pemeriksaan, serta tidak ada antrean delivery historis yang
   dilepas otomatis hanya karena teks status provider lama.
3. Gunakan satu transaksi uji yang sah pada jalur uji yang sudah ada atau transaksi
   uji operasional yang secara terpisah disetujui Owner. Verifikasi webhook/polling,
   status provider, jumlah, satu pesan akses, Resend, dan penanganan timeout.
   Cocokkan seluruh settlement yang masuk sepanjang cutover dengan Order ID.
4. Set ACCOUNT_MONITOR_MINI_APP=1 pada deployment Hyper Store yang sudah lolos
   langkah 2 dan 3. Dari aplikasi Telegram asli verifikasi launcher di chat pribadi,
   Owner dan Super Admin, penolakan Admin biasa, pencabutan hak ketika terbuka, serta
   membuka ulang saat sesi kedaluwarsa. Gunakan akun dan grup uji untuk telepon,
   OTP, 2FA, QR, discovery, dan join request. Verifikasi check manual saat otomatis OFF,
   Kill Switch, notifikasi Telegram dan reopen progres. Kembalikan toggle uji
   ke nilai sebelum smoke test.
5. Verifikasi ZIP v5 dan riwayat backup. Bandingkan latency database dan Telegram,
   CPU/RAM, koneksi PostgreSQL, antrean, response 5xx/429, jumlah timeout, dan error
   webhook terhadap baseline. Cek lagi setelah 15–30 menit dan setelah siklus
   backup terjadwal. Pantau late payment dan delivery uncertain secara manual.

## Kapan hentikan rollout

Hentikan jika muncul bukti settlement hilang atau berganda, undangan salah tujuan,
delivery duplikat, migrasi gagal atau locking berkepanjangan, hak admin salah,
Mini App menerima user tanpa hak, session Telegram baru tersimpan setelah grant
dicabut, service berulang kali gagal boot, atau resource/error memburuk secara
material terhadap baseline. Tahan keluarnya undangan dengan menghentikan poller
yang melakukan delivery selama rekonsiliasi jika ada indikasi duplikasi.

## Rollback antarmuka dan service Account Monitor

Matikan ACCOUNT_MONITOR_MINI_APP pada Hyper Store terlebih dahulu. Panel chat dan
notifikasi kembali ke jalur sebelumnya, sementara 18 revisi Hyper Store tetap aktif.
Jika kegagalan ada di backend Account Monitor, kembali ke commit review 15 revisi
yang mendukung Super Admin atau ke deployment sehat yang tercatat. Pertahankan
database, session, dan kunci. Deployment lama sebelum review 15 revisi tetap bisa
melayani akses Owner, tetapi belum mendukung enrollment Super Admin.

## Rollback transaksi, delivery, dan migrasi Hyper Store

1. Hentikan pergantian versi dan drain/hentikan poller. Ambil snapshot PostgreSQL
   setelah insiden serta catat waktu terakhir webhook/polling terproses. Export
   status order berubah, bukti pembayaran, link yang sudah dikirim, dan job
   broadcast aktif ke lokasi operator yang terbatas.
2. Pilih untuk rollback patch penyebab dengan mempertahankan mesin delivery review
   jika memungkinkan. Sebelum memakai commit production lama, tutup akses buyer
   selama persiapan dan tandai row yang mungkin sempat dikirim. Versi lama Resend
   hanya mengenali penanda delivery status pending. SQL berikut hanya dijalankan
   setelah snapshot dan persetujuan rollback, saat kedua versi poller berhenti.

   ```sql
   BEGIN;
   UPDATE orders
      SET delivery_status='pending',
          sent_link=COALESCE(NULLIF(sent_link,''),'pending')
    WHERE status='completed' AND delivery_status IN ('dispatching','uncertain')
   RETURNING id, order_id;
   COMMIT;
   ```

   Pertahankan set hasil secara privat. Untuk preparing yang terhenti, periksa bahwa
   tidak ada dispatch dan tentukan tindakan manual. Jangan kosongkan penanda pending
   atau set ulang status menjadi not_sent bila hasil Telegram ambigu. Cocokkan
   settlement canceled/rejected yang terverifikasi dan invoice pengganti dengan data
   provider sebelum pelepasan akses atau refund. Audit antrian broadcast sebelum resume.
3. Kembalikan aplikasi dengan database yang sama, tanpa drop kolom/tabel dan tanpa
   menimpa database terbaru menggunakan backup pra-rilis. Verifikasi init, webhook,
   polling, serta satu pesan akses untuk invoice uji. Rekonsiliasi semua settlement
   pada jeda cutover sesuai waktu provider dan ID transaksi. Cek bahwa admin tidak
   mencoba Resend pada order ambigu. Untuk rilis ulang, migrasi membaca penanda lama
   dan mengembalikan order pending ambigu ke pemeriksaan.
4. Jika database rusak, restore backup ke database terisolasi, validasi relasi dan
   sequence, lalu rekonsiliasi settlement dan delivery yang terjadi sesudah backup.
   Cutover database, perubahan DSN, atau restore production memerlukan persetujuan
   tersendiri. Ikuti DATABASE_RECOVERY.md.

## Maintenance dan failover pembayaran

- Pertahankan nilai `maintenance` existing. Dua kunci teks bersifat opsional dan
  memakai default jika belum disetel. Pada satu poller, perubahan berlaku setelah
  penyimpanan. Saat aktif, uji /start dan deep link dari buyer biasa, satu tombol
  katalog lama, satu tombol Lanjut Bayar lama, serta Resend. Tombol callback memberi
  toast. Tombol URL, tautan invoice yang sudah terbit, dan QR yang sudah diterima
  tetap bisa dipakai. Uji Owner, Super Admin, admin biasa, dan user yang baru dicabut
  grant-nya. Uji edit, preview pesan, preview toast, cancel, dan reset.
- Setting opsional existing `SHOPEEPAY_FALLBACK_ENABLED`,
  `AUTOGOPAY_CIRCUIT_FAILURES`, `AUTOGOPAY_CIRCUIT_COOLDOWN_SECONDS` dan
  `AUTOGOPAY_MAX_CONCURRENT_REQUESTS` memakai nilai existing. Verifikasi akses
  merchant ShopeePay saat smoke test diizinkan. Circuit pembuatan terpisah dari
  pengecekan invoice lama. Setelah cooldown, maksimal satu order nyata menjadi
  percobaan pemulihan per gateway, dan dua keberhasilan mengembalikan prioritas
  GoPay. Restart me-reset circuit in-memory. Hindari sengaja memicu gangguan
  provider di production.
- Reservasi invoice dan bukti settlement memakai tabel `orders` existing.
  Status `invoice_unresolved` sudah durable sebelum request ke provider.
  Sebelum cutover dan rollback, inventaris baris itu bersama waiting/pending,
  settlement dan delivery. Monitor p50/p95/p99, timeout pembuatan per gateway,
  jumlah order dialihkan, jumlah order unresolved, HTTP webhook 4xx/5xx, CPU,
  memori, koneksi DB dan notifikasi gangguan tiap 15–30 menit selama rollout.
- Bila /cari menampilkan pembuatan invoice belum terkonfirmasi, catat Order ID
  dan cek dashboard merchant atau support AutoGoPay. Generate GoPay/ShopeePay
  hanya menerima nominal. ID provider diperlukan untuk lookup. Waktu, nominal,
  atau kemiripan nama tidak cukup untuk mengaitkan pembayaran ke buyer.
  Pertahankan hold sampai nasib transaksi dibuktikan. Bila referensi terverifikasi,
  rekonsiliasi lewat operator yang berwenang dengan audit trail, sesuai langkah
  di bawah.

### Penanganan terotorisasi atas invoice unresolved

1. Operator simpan snapshot, Order ID, status awal, bukti provider serta keputusan
   peninjauan. Tahan pembuatan invoice untuk buyer terkait sampai rekonsiliasi.
2. Jika bukti memastikan request ditolak, atau invoice sudah kedaluwarsa/batal
   tanpa settlement, ubah hanya row terverifikasi dari `invoice_unresolved` ke
   `invoice_failed` dengan kondisi `order_id` yang tepat, provider yang sama,
   `provider_transaction_id IS NULL` dan `payment_verified_at IS NULL`. Periksa
   hasil perubahan tepat satu baris. Sesudahnya buyer dapat mencoba sekali lagi.
3. Jika bukti otoritatif dapat mengaitkan ID provider dan nominal ke order tersebut,
   operator dapat mengikat ID secara transaksional pada row yang sama, dengan kondisi
   awal di atas, serta menyimpan nominal terverifikasi dan masa berlaku provider.
   Gunakan status `waiting` dan pertahankan `payment_verified_at` kosong untuk
   diproses oleh verifikasi provider existing. Verifikasi bahwa ID belum dipakai
   order lain, lalu mulai polling order melalui /start dengan maintenance OFF,
   atau gunakan pemeriksaan admin existing yang memverifikasi provider. Konfirmasi
   hasil untuk order itu dan pastikan hanya satu delivery. Jangan ubah status
   langsung menjadi completed atau kirim link secara manual tanpa verifikasi.
4. Jika informasi masih ambigu, lanjutkan peninjauan dengan provider. Pembelian
   dari buyer lain tetap dapat diterima pada gateway yang tersedia.

### Rollback perubahan invoice dan maintenance

- Menonaktifkan Mini App hanya mengembalikan panel chat Account Monitor. Rollback
  ini mencakup antarmuka saja. Toggle maintenance mengubah akses buyer tanpa
  mengubah worker pembayaran, delivery atau versi kode.
- Untuk rollback Hyper Store, utamakan patch yang mempertahankan pemeriksaan
  status `invoice_unresolved` serta delivery idempotent. Jika harus menjalankan
  versi sebelum revisi 17, drain poller, snapshot pascainsiden, dan rekonsiliasi
  semua hold sebelum traffic buyer aktif lagi. Versi lama tidak memeriksa hold
  ini. Pertahankan status waiting/pending untuk ID provider yang sudah dikenal
  agar webhook/poller dapat memverifikasi. Jangan aktifkan buyer traffic pada
  versi lama selama masih ada hold yang belum ditangani.
- Jangan restore snapshot lama di atas database berjalan. Skema untuk revisi 16–17
  tidak memerlukan DDL. Pertahankan kunci setting, order baru, bukti pembayaran,
  sequence, session, dan delivery marker saat rollback kode. Jika rollback juga
  melewati revisi 1–15, ikuti pemetaan delivery dan rekonsiliasi sesudah snapshot
  seperti langkah di atas.


## User Registry dan audience broadcast

1. Ambil backup dan catat status job broadcast serta jumlah penerima per status.
   Mulai cutover saat tidak ada job berjalan. Pertahankan status sending/uncertain
   agar hasil ambigu tidak dilepas ulang. Pada start pertama, bootstrap broadcast
   membuat satu tabel registry dan satu indeks eligible. Migrasi lokal mengambil
   ID dari orders, penerima broadcast privat yang terbukti, Claim Free privat dan
   testimoni tertaut. Setting internal `user_registry_history_seeded` mencatat
   backfill satu kali. Status dan data transaksi lama tetap tersimpan.
2. Tambahkan bukti chat pribadi dari audit secara terpisah setelah Owner menyetujui
   release dan operator memverifikasi file privat yang sudah diuji. Format adalah
   array JSON berisi `user_id`, `first_seen`, dan `last_seen` dari sumber yang
   membuktikan chat privat. Hindari log mentah, ID anggota grup, dan file yang
   sumbernya tidak terverifikasi. Jangan masukkan bukti privat ke repository.
   Jalankan secara terkontrol saat poller idle, sesudah skema baru tersedia, dan
   simpan angka hasil tanpa ID pada catatan deployment.

   ```bash
   python - "$REGISTRY_EVIDENCE_FILE" <<'PY'
   import json
   import sys
   from pathlib import Path
   import bot
   import user_registry

   evidence = user_registry.historical_evidence(json.loads(Path(sys.argv[1]).read_text()))
   bot.init_pool()
   try:
       with bot._blast_transaction() as cursor:
           before = user_registry.statistics(cursor)["total"]
           user_registry.import_evidence(cursor, evidence)
           after = user_registry.statistics(cursor)["total"]
       print(f"Input bukti {len(evidence)}, tambahan {after-before}, total registry {after}")
   finally:
       bot._pool.closeall()
   PY
   ```

3. Verifikasi Panel Admin → Statistik Pengguna, jumlah preview setiap audiens,
   dan registry akun uji yang hanya /start selama maintenance. Uji
   /stop_broadcast, /resume_broadcast, pengguna diban, serta simulasi penolakan
   permanen dan sementara di lingkungan aman. Pertahankan notifikasi transaksi.
   Pengujian live memakai akun sendiri atau grup uji yang disetujui, tanpa
   memulai job promosi massal. Pantau p95 /start dan katalog, pool, CPU/RAM,
   volume database, laju enqueue, rate-limit Telegram dan status tidak pasti.
4. Untuk rollback registry, jeda job aktif dan simpan ZIP v5 serta snapshot
   database terbaru. Pertahankan tabel registry dan preferensi. Sebelum kembali
   ke implementasi broadcast lama yang belum memeriksa opt-out dan reachability,
   hentikan promosi. Lanjutkan hanya setelah versi yang menerapkan filter tersebut
   kembali aktif. Pemulihan dari ZIP v4 membangun registry dari riwayat yang
   tersedia. Gunakan ZIP v5/snapshot terbaru untuk mengembalikan preferensi dan
   status registry yang telah dikumpulkan.

## Gerbang rilis Hyper Store AWS setelah Phase 2A

- Jalankan suite CI kandidat dengan PostgreSQL terisolasi dan fixture upgrade
  `41e8065`. Pastikan hasilnya hijau dan jumlah tes yang dilewati nol.
- Sebelum dan sesudah rollout, validasi `nginx -t`, HTTPS publik dan route
  efektif `/webhook/autogopay` ke listener production di port `18080`.
  Korelasikan probe GET berpenanda unik dengan HTTP 405 dan log production.
  Pastikan probe tersebut tidak mencapai staging di port `8080`.
- Gunakan fixture HMAC terisolasi untuk uji signature. Cocokkan callback
  organik, settlement dan delivery untuk membuktikan end-to-end production.
  Jika belum ada callback organik, catat verifikasi end-to-end masih tertunda.
- Tahan rollout jika routing salah, ada poller ganda, atau bukti CI belum hijau.
  Jika rollback aplikasi diperlukan, simpan referensi invoice dan daftar
  review yang tertunda. Versi sebelum Phase 2B tidak membaca penanda cancel
  baru. Pertahankan routing NGINX dan transaksi yang tercatat sejak rollout.
