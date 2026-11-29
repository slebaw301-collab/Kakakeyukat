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
   jumlah tabel, dan hasil validasi. ZIP v4 diuji lokal dan tersedia dari kode review.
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
5. Verifikasi ZIP v4 dan riwayat backup. Bandingkan latency database dan Telegram,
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
notifikasi kembali ke jalur sebelumnya, sementara 15 revisi Hyper Store tetap aktif.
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
