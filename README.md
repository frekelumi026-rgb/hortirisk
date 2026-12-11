# Pipeline Big Data Hortikultura Tomohon

IoT Simulator (8 node) → MQTT Broker (HiveMQ) → Collector & AI Engine (+ Open-Meteo, + zero-shot NLI DeBERTa) → SQLite & CSV → Power BI

## 1. Struktur folder

```
hortirisk/
├── iot_simulator.py        # simulator 8 node -> publish MQTT tiap 1 detik
├── data_collector_ai.py    # subscribe MQTT + Open-Meteo + klasifikasi risiko + SQLite + CSV
├── bandingkan_premis.py    # opsional: uji pembanding premis Indonesia vs Inggris
├── bandingkan_premis.csv   # keluaran uji pembanding (opsional)
├── requirements.txt
├── _.env.example           # salin menjadi .env
├── README.md
├── hortikultura.db         # SQLite: tabel sensor_data & risk_assessment (hasil pengambilan)
└── hortikultura.csv        # hasil join untuk Power BI
```

Nilai bawaan `DB_PATH` dan `CSV_PATH` adalah `data/hortikultura.db` dan `data/hortikultura.csv`.
Berkas contoh pada repo ini berada di direktori utama; jika ingin memakai lokasi tersebut,
tulis `DB_PATH=hortikultura.db` dan `CSV_PATH=hortikultura.csv` di berkas `.env`.

## 2. Instalasi

Butuh Python 3.9+ (disarankan 3.10+).

```bash
python -m venv .venv
# Windows : .venv\Scripts\activate
# Linux/macOS : source .venv/bin/activate
pip install -r requirements.txt
cp _.env.example .env       # Windows: copy _.env.example .env
```

Instalasi `torch` cukup besar (beberapa ratus MB hingga >1 GB). Unduhan model DeBERTa-large
(~1,7 GB) terjadi otomatis pada saat collector pertama kali dijalankan (butuh internet) dan
disimpan di cache Hugging Face.

> **Penting – topik MQTT:** `broker.hivemq.com` adalah broker publik. Ubah `MQTT_TOPIC_PREFIX`
> di `.env` menjadi nama unik (mis. `hortikultura/mikroklimat-kelompokX`) agar tidak tercampur data
> orang lain. Collector juga menolak paket dengan `node_id` di luar NODE-01..NODE-08.

## 3. Menjalankan (dua terminal terpisah)

Terminal 1 – collector (jalankan lebih dulu agar tidak ada paket yang terlewat):

```bash
python data_collector_ai.py
```

Terminal 2 – simulator:

```bash
python iot_simulator.py
```

Hentikan keduanya dengan `Ctrl+C` (graceful shutdown: antrean dikosongkan, batch terakhir
di-commit, CSV terakhir ditulis).

Opsi simulator: `--period 600` (lama 1 "hari simulasi", default 1800 detik), `--count 20` (berhenti
setelah 20 putaran), `--broker`, `--prefix`, `--interval`.

### Mengapa 8 node dalam satu proses?
Simulator memakai **satu proses, satu koneksi MQTT, satu loop**: tiap detik loop membuat 8 paket
(satu per node) lalu mem-publish ke `<prefix>/<node_id>`. Ini opsi paling sederhana (cukup satu
terminal, tanpa argumen `--node`, tanpa 8 koneksi), dan tetap memenuhi "8 node, tiap 1 detik".

## 4. Alur data & konfigurasi

| Komponen | Keterangan |
|---|---|
| Simulator | 4 parameter: suhu, kelembapan udara, kelembapan tanah, cahaya (rentang realistis dataran tinggi) |
| Open-Meteo | 3 parameter: curah hujan, angin, tekanan. Satu koordinat Tomohon, polling `WEATHER_POLL_SECONDS` (600 s). Nilai null → memakai nilai valid terakhir, jika belum ada disimpan NULL |
| `sensor_data` | **semua** paket 1 detik disimpan apa adanya (tujuh parameter), insert parametris, commit per batch |
| `risk_assessment` | tiap `INFERENCE_INTERVAL_SECONDS` (60 s), sampel terbaru tiap node diklasifikasi (pengambilan sampel waktu, bukan agregasi) |
| Ambang kepercayaan | `CONFIDENCE_THRESHOLD` (0,50): bila skor tertinggi < ambang, label dikembalikan ke "Risiko Sedang" (fallback netral); `risk_score` tetap skor asli sehingga bisa disaring di Power BI |
| CSV | tiap `CSV_FLUSH_SECONDS` (60 s); tiap baris sensor digabung dengan penilaian risiko terakhir node yang sama. Baris sebelum penilaian pertama sebuah node punya `risk_label` kosong |

Satu koordinat berarti curah hujan, angin, dan tekanan **sama** untuk kedelapan node pada
saat yang sama (sesuai desain Bab I/II).

## 5. Membuka CSV di Power BI Desktop

1. **Home → Get data → Text/CSV** → pilih `data/hortikultura.csv`.
2. Klik **Transform Data**, lalu pada langkah *Source* ubah **Locale** ke **English (United States)**
   (agar titik desimal `24.2` tidak salah dibaca pada pengaturan regional Indonesia).
3. Atur tipe data: `timestamp` → *Date/Time/Timezone*; kolom parameter → *Decimal Number*.
4. **Close & Apply**. Untuk memperbarui saat collector berjalan, klik **Refresh** (atau atur
   *Scheduled refresh* bila dipublikasikan ke Power BI Service dengan gateway).
5. Ide visual: kartu suhu/kelembapan terbaru per node, garis tren per node, peta/tabel
   lokasi dengan `risk_label` sebagai warna, slicer komoditas.

Jika Power BI sedang membuka file saat ekspor, collector melewati ekspor siklus itu dan mencoba
lagi pada siklus berikutnya (file ditulis atomik lewat file sementara).

## 6. Kebutuhan memori / GPU model DeBERTa-v3-large

- Model ±435 juta parameter: bobot ±1,7 GB (FP32). Perkirakan **RAM 4–6 GB bebas** saat CPU,
  atau **VRAM ±2–3 GB** bila GPU CUDA.
- Dengan GPU (`torch.cuda.is_available()` = True) inferensi 8 node hanya beberapa detik. **Tanpa GPU**
  collector otomatis ke CPU dan menampilkan peringatan; 8 node (24 pasangan premis–hipotesis) bisa
  memakan puluhan detik per siklus, masih aman terhadap interval 60 detik.
- Laptop tanpa GPU dengan RAM 8 GB: gunakan model lebih kecil lewat `.env`, mis.
  `MODEL_NAME=MoritzLaurer/DeBERTa-v3-base-mnli-fever-anli`. Model utama tetap yang dituliskan di laporan;
  jelaskan override ini sebagai penyesuaian perangkat demo.
- Jika model gagal dimuat, pengumpulan data tetap berjalan; hanya `risk_assessment` yang kosong.
- Inferensi tidak dilakukan 8×/detik; seluruh paket detik tetap tersimpan di `sensor_data`.

## 7. Catatan metodologis (jujur untuk laporan)

- Model NLI tersebut dilatih terutama pada data berbahasa Inggris. Premis/hipotesis berbahasa Indonesia
  bisa menghasilkan skor yang kurang tegas (mendekati 0,33 untuk tiga label). Itulah fungsi ambang
  kepercayaan. Bila skor terlalu sering di bawah ambang, ubah template/premis atau turunkan ambang.
- Data sensor bersifat simulasi, sehingga tidak ada label kebenaran (ground truth) untuk menghitung akurasi.
  Laporan sebaiknya menyebut klasifikasi sebagai demonstrasi pipeline, bukan validasi agronomis.
- Skrip opsional `bandingkan_premis.py` menjalankan uji pembanding premis bahasa Indonesia dan Inggris tanpa
  menimpa `hortikultura.db` maupun `hortikultura.csv`. Keluarannya `bandingkan_premis.csv` dibahas pada Bab IV
  laporan. Jalankan dengan `python bandingkan_premis.py` setelah model tersedia di cache Hugging Face.

## 8. Pemecahan masalah singkat

| Gejala | Solusi |
|---|---|
| Collector tidak menerima paket | Pastikan `MQTT_TOPIC_PREFIX` sama di simulator & collector; cek internet/port 1883 |
| `Open-Meteo ... gagal` | Cek internet; collector tetap jalan dan menyimpan kolom cuaca NULL / nilai terakhir |
| `GPU CUDA tidak ditemukan` | Normal pada laptop biasa; pakai CPU atau model lebih kecil |
| Zona waktu tidak ditemukan (Windows) | Kedua skrip memakai `Asia/Makassar`; bila paket *tzdata* tidak tersedia, kode memakai fallback UTC+8. Opsional: `pip install tzdata` |
