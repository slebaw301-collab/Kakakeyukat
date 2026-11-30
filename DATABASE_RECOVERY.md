# Pemulihan database Hyper Store

Backup ZIP versi 5.0 berisi satu snapshot PostgreSQL yang konsisten untuk semua tabel
operasional bot. Lihat `manifest.json` untuk jumlah baris dan checksum SHA-256.
`backup.json` adalah sumber restore. CSV tetap tersedia untuk pemeriksaan manual.
Registry pengguna, status keterjangkauan, dan preferensi promosi ikut dalam JSON.
Restore juga menerima ZIP v4 yang valid. Registry dibentuk dari tabel historis yang
dipulihkan saat restore v4. ZIP v3 legacy tetap memakai jalur merge JSON Owner/
Super Admin dengan `backup.json` dari ZIP tersebut, termasuk pengisian registry
untuk order tambahan. Gunakan database lokal terisolasi saat menguji pemulihan.
Checksum mendeteksi kerusakan file. Gunakan ZIP yang berasal dari akun admin resmi.
Simpan ZIP secara privat karena berisi data pembeli dan undangan Telegram.

## Validasi dan simulasi restore

1. Gunakan salinan offline dari backup dan checkout yang mendukung versi ZIP tersebut.
2. Pasang dependensi dari `requirements.txt`. Validasi file dengan
   `python database_backup.py backup.zip`.
3. Buat database PostgreSQL kosong pada server pengujian lokal melalui Unix socket.
   Contohnya `createdb -h /var/run/postgresql -U postgres hyper_store_restore_trial`.
4. Jalankan `python database_backup.py backup.zip --database hyper_store_restore_trial`.
   Sesuaikan `--socket-dir`, `--port`, dan `--user` dengan server lokal. Perintah
   menginisialisasi skema yang sesuai dengan checkout, menguji tipe dan kolom,
   memulihkan dalam satu transaksi, lalu memeriksa jumlah baris dan sequence.
   Untuk cluster lab TCP di mesin ini, gunakan `--local-tcp --port PORT_LAB`.
   Target tetap harus kosong dan bernama `hyper_store_restore_*`.
5. Pastikan transaksi, relasi undangan dan penerima broadcast, konfigurasi, ID, serta
   akun admin cocok dengan backup. Jalankan bot hanya dengan token dan endpoint
   pembayaran pengujian serta setelah meninjau antrean dari snapshot. Snapshot
   operasional dapat memuat antrean aktif, undangan, atau ID tujuan asli.

Backup versi 3 dan export JSON lama tetap dapat dibaca lewat mekanisme import JSON
existing sebagai pemulihan parsial. Extract `backup.json` dari ZIP lama sebelum
import. Format lama tidak menyimpan seluruh tabel dan metadata yang diperlukan
untuk restore lengkap. Jangan gunakan import JSON untuk ZIP lengkap versi 4.0 atau 5.0.

## Pemulihan operasional

Untuk insiden production, hentikan penulisan dan pengiriman di deployment yang
bermasalah, simpan snapshot database saat insiden, dan pulihkan dari ZIP terverifikasi
ke database terisolasi. Tinjau transaksi yang berubah setelah snapshot, status
delivery ambigu, serta antrean broadcast sebelum cutover. Perubahan DSN production
dan cutover memerlukan persetujuan Owner. Pertahankan database sumber untuk rollback
dan rekonsiliasi. Identitas Owner utama tetap ditentukan oleh konfigurasi deployment.

Account Monitor memakai PostgreSQL terpisah. Backup bot tidak mencakup session
Telegram atau secret dari layanan tersebut. Gunakan snapshot terbatas akses pada
volume database Account Monitor, pertahankan kunci enkripsi session yang sudah ada
di penyimpanan rahasia terpisah, dan uji restore dengan worker otomatis dinonaktifkan.
