#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
data_collector_ai.py
====================
Collector & AI Engine:
  1. Subscribe MQTT  -> menerima paket sensor 1 detik dari 8 node.
  2. Polling Open-Meteo (satu koordinat Tomohon) -> curah hujan, angin, tekanan.
  3. Gabungkan paket sensor + cuaca terbaru -> simpan APA ADANYA ke tabel sensor_data.
  4. Tiap INFERENCE_INTERVAL_SECONDS, ambil sampel TERBARU tiap node dan klasifikasikan
     risikonya dengan zero-shot NLI (DeBERTa) -> tabel risk_assessment.
  5. Ekspor berkala hasil join sensor_data + risk_assessment ke CSV untuk Power BI.

Desain thread (semua dipisah lewat queue.Queue agar tidak saling memblokir):
  - thread jaringan paho (MQTT)  : on_message -> write_queue
  - thread cuaca                 : polling Open-Meteo -> WeatherState (dibaca MQTT thread)
  - thread inferensi AI          : membaca sampel terbaru -> write_queue
  - thread penulis (writer)      : SATU-SATUNYA yang menulis ke SQLite (batch + commit berkala)
  - thread ekspor CSV            : membaca SQLite (koneksi sendiri, mode WAL) -> CSV
Ctrl+C -> semua thread dihentikan rapi, antrean dikosongkan, CSV terakhir ditulis.
"""

import csv
import json
import logging
import math
import os
import queue
import signal
import sqlite3
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
import requests
from dotenv import load_dotenv

try:
    from zoneinfo import ZoneInfo  # noqa: F401
except Exception:  # pragma: no cover
    pass

load_dotenv()


# ==========================================================================
# KONFIGURASI (dibaca dari .env; nilai default aman untuk demo)
# ==========================================================================
def _env(nama, default, cast=str):
    nilai = os.getenv(nama)
    if nilai is None or nilai.strip() == "":
        return default
    try:
        return cast(nilai.strip())
    except ValueError:
        raise SystemExit(f"Konfigurasi {nama} tidak valid: {nilai!r}")


MQTT_BROKER = _env("MQTT_BROKER", "broker.hivemq.com")
MQTT_PORT = _env("MQTT_PORT", 1883, int)
MQTT_TOPIC_PREFIX = _env("MQTT_TOPIC_PREFIX", "hortikultura/mikroklimat")

LATITUDE = _env("LATITUDE", 1.33, float)           # satu koordinat Tomohon
LONGITUDE = _env("LONGITUDE", 124.84, float)
WEATHER_POLL_SECONDS = _env("WEATHER_POLL_SECONDS", 600, int)

INFERENCE_INTERVAL_SECONDS = _env("INFERENCE_INTERVAL_SECONDS", 60, int)
MODEL_NAME = _env("MODEL_NAME", "MoritzLaurer/DeBERTa-v3-large-mnli-fever-anli-ling-wanli")

# AMBANG KEPERCAYAAN (confidence threshold)
# -----------------------------------------
# Dengan 3 label, tebakan acak ~0,33. Jika skor label tertinggi < CONFIDENCE_THRESHOLD,
# model dianggap TIDAK yakin; hasilnya dikembalikan ke label netral LOW_CONF_FALLBACK_LABEL
# (sikap konservatif: "waspada"), bukan memaksa "Rendah"/"Tinggi" dari skor yang tipis.
# Nilai risk_score yang tersimpan tetap skor asli label tertinggi, sehingga di Power BI
# Anda bisa menyaring/menandai baris berkepercayaan rendah (risk_score < ambang).
CONFIDENCE_THRESHOLD = _env("CONFIDENCE_THRESHOLD", 0.50, float)
LOW_CONF_FALLBACK_LABEL = "Risiko Sedang"

DB_PATH = _env("DB_PATH", "data/hortikultura.db")
CSV_PATH = _env("CSV_PATH", "data/hortikultura.csv")
CSV_FLUSH_SECONDS = _env("CSV_FLUSH_SECONDS", 60, int)
DB_BATCH_SIZE = _env("DB_BATCH_SIZE", 40, int)           # commit tiap N baris ...
DB_BATCH_SECONDS = _env("DB_BATCH_SECONDS", 5.0, float)  # ... atau tiap N detik
LOG_LEVEL = _env("LOG_LEVEL", "INFO")

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"
CANDIDATE_LABELS = ["Risiko Rendah", "Risiko Sedang", "Risiko Tinggi"]
HYPOTHESIS_TEMPLATE = "Kondisi lingkungan ini menandakan {}."

# Urutan 8 node (dipakai juga untuk validasi: topik publik bisa dimasuki pihak lain)
NODE_ORDER = ["NODE-01", "NODE-02", "NODE-03", "NODE-04",
              "NODE-05", "NODE-06", "NODE-07", "NODE-08"]

PARAM_SENSOR = ["suhu_udara_c", "kelembapan_udara_pct",
                "kelembapan_tanah_pct", "intensitas_cahaya_lux"]
PARAM_CUACA = ["curah_hujan_mm", "kecepatan_angin_kmh", "tekanan_udara_hpa"]
KOLOM_SENSOR = ["timestamp", "node_id", "lokasi", "komoditas"] + PARAM_SENSOR + PARAM_CUACA
KOLOM_RISIKO = ["timestamp", "node_id", "lokasi", "komoditas", "risk_label", "risk_score"]

log = logging.getLogger("collector")

# Objek bersama antar-thread
stop_event = threading.Event()
write_queue = queue.Queue(maxsize=20000)   # item: ("sensor", dict) | ("risk", dict) | None
latest = {}                                # node_id -> rekaman sensor terbaru (lengkap dgn cuaca)
latest_lock = threading.Lock()
weather_first_try = threading.Event()


# ==========================================================================
# STATE CUACA (thread-safe)
# ==========================================================================
def _angka(v):
    """Ubah ke float; None / NaN / teks tak valid -> None (aman terhadap null API)."""
    if v is None:
        return None
    try:
        f = float(v)
    except (TypeError, ValueError):
        return None
    return None if math.isnan(f) else f


class WeatherState:
    def __init__(self):
        self._lock = threading.Lock()
        self._data = {k: None for k in PARAM_CUACA}
        self.diperbarui = None

    def perbarui(self, baru):
        """Jika nilai baru None, pertahankan nilai valid terakhir (carry-forward)."""
        with self._lock:
            for k in PARAM_CUACA:
                if baru.get(k) is not None:
                    self._data[k] = baru[k]
                elif self._data[k] is not None:
                    log.warning("Open-Meteo: %s null, memakai nilai terakhir %.1f", k, self._data[k])
                else:
                    log.warning("Open-Meteo: %s null dan belum ada nilai sebelumnya (disimpan NULL)", k)
            self.diperbarui = datetime.now().isoformat(timespec="seconds")

    def ambil(self):
        with self._lock:
            return dict(self._data)


weather = WeatherState()


def ambil_cuaca():
    """HTTP GET Open-Meteo lalu petakan ke nama kolom proyek."""
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "current": "precipitation,wind_speed_10m,surface_pressure",
        "timezone": "Asia/Manado",
        "wind_speed_unit": "kmh",
    }
    r = requests.get(OPEN_METEO_URL, params=params, timeout=15)
    r.raise_for_status()
    cur = (r.json() or {}).get("current") or {}
    return {
        "curah_hujan_mm": _angka(cur.get("precipitation")),
        "kecepatan_angin_kmh": _angka(cur.get("wind_speed_10m")),
        "tekanan_udara_hpa": _angka(cur.get("surface_pressure")),
    }


def weather_worker():
    while not stop_event.is_set():
        try:
            hasil = ambil_cuaca()
            weather.perbarui(hasil)
            log.info("Open-Meteo OK | hujan=%s mm | angin=%s km/jam | tekanan=%s hPa",
                     hasil["curah_hujan_mm"], hasil["kecepatan_angin_kmh"], hasil["tekanan_udara_hpa"])
        except Exception as e:  # jaringan putus, HTTP error, JSON rusak, dst.
            log.warning("Gagal mengambil Open-Meteo: %s (coba lagi %d detik lagi)", e, WEATHER_POLL_SECONDS)
        weather_first_try.set()
        stop_event.wait(WEATHER_POLL_SECONDS)


# ==========================================================================
# DATABASE
# ==========================================================================
SKEMA = """
CREATE TABLE IF NOT EXISTS sensor_data (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    node_id TEXT NOT NULL,
    lokasi TEXT,
    komoditas TEXT,
    suhu_udara_c REAL,
    kelembapan_udara_pct REAL,
    kelembapan_tanah_pct REAL,
    intensitas_cahaya_lux REAL,
    curah_hujan_mm REAL,
    kecepatan_angin_kmh REAL,
    tekanan_udara_hpa REAL
);
CREATE INDEX IF NOT EXISTS idx_sensor_ts ON sensor_data (timestamp);
CREATE INDEX IF NOT EXISTS idx_sensor_node_ts ON sensor_data (node_id, timestamp);

CREATE TABLE IF NOT EXISTS risk_assessment (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    timestamp TEXT NOT NULL,
    node_id TEXT NOT NULL,
    lokasi TEXT,
    komoditas TEXT,
    risk_label TEXT NOT NULL,
    risk_score REAL
);
CREATE INDEX IF NOT EXISTS idx_risk_ts ON risk_assessment (timestamp);
CREATE INDEX IF NOT EXISTS idx_risk_node_ts ON risk_assessment (node_id, timestamp);
"""

SQL_INSERT_SENSOR = (f"INSERT INTO sensor_data ({', '.join(KOLOM_SENSOR)}) "
                     f"VALUES ({', '.join('?' * len(KOLOM_SENSOR))})")
SQL_INSERT_RISIKO = (f"INSERT INTO risk_assessment ({', '.join(KOLOM_RISIKO)}) "
                     f"VALUES ({', '.join('?' * len(KOLOM_RISIKO))})")


def buka_db():
    folder = os.path.dirname(DB_PATH)
    if folder:
        os.makedirs(folder, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    conn.execute("PRAGMA journal_mode=WAL")      # pembaca (CSV) tidak memblokir penulis
    conn.execute("PRAGMA synchronous=NORMAL")
    return conn


def init_db():
    conn = buka_db()
    conn.executescript(SKEMA)
    conn.commit()
    conn.close()


def writer_worker():
    """Satu-satunya penulis DB: kumpulkan baris di buffer, tulis per batch (executemany)."""
    conn = buka_db()
    buf_sensor, buf_risiko = [], []
    terakhir_flush = time.monotonic()
    selesai = False

    def flush():
        nonlocal buf_sensor, buf_risiko, terakhir_flush
        if not buf_sensor and not buf_risiko:
            terakhir_flush = time.monotonic()
            return
        try:
            if buf_sensor:
                conn.executemany(SQL_INSERT_SENSOR, buf_sensor)
            if buf_risiko:
                conn.executemany(SQL_INSERT_RISIKO, buf_risiko)
            conn.commit()
            log.info("DB commit | sensor_data +%d baris | risk_assessment +%d baris",
                     len(buf_sensor), len(buf_risiko))
            buf_sensor, buf_risiko = [], []
        except sqlite3.Error as e:
            conn.rollback()
            log.error("Gagal menulis batch ke SQLite: %s", e)
            if len(buf_sensor) > 20000:   # cegah buffer membengkak tanpa batas
                buf_sensor, buf_risiko = [], []
        terakhir_flush = time.monotonic()

    while not selesai:
        try:
            item = write_queue.get(timeout=1.0)
        except queue.Empty:
            item = "kosong"
        if item is None:                  # sentinel: berhenti setelah antrean habis
            selesai = True
        elif item != "kosong":
            jenis, rec = item
            if jenis == "sensor":
                buf_sensor.append(tuple(rec[k] for k in KOLOM_SENSOR))
            else:
                buf_risiko.append(tuple(rec[k] for k in KOLOM_RISIKO))
        if (selesai
                or len(buf_sensor) + len(buf_risiko) >= DB_BATCH_SIZE
                or time.monotonic() - terakhir_flush >= DB_BATCH_SECONDS):
            flush()
    conn.close()


# ==========================================================================
# CSV (hasil join data + risiko, untuk Power BI)
# ==========================================================================
# Setiap baris sensor digabung dengan penilaian risiko TERAKHIR milik node yang sama
# pada waktu <= timestamp baris tsb (timestamp ISO satu zona -> urutan teks = urutan waktu).
SQL_EXPORT = """
SELECT s.id, s.timestamp, s.node_id, s.lokasi, s.komoditas,
       s.suhu_udara_c, s.kelembapan_udara_pct, s.kelembapan_tanah_pct,
       s.intensitas_cahaya_lux, s.curah_hujan_mm, s.kecepatan_angin_kmh,
       s.tekanan_udara_hpa,
       (SELECT r.risk_label FROM risk_assessment r
         WHERE r.node_id = s.node_id AND r.timestamp <= s.timestamp
         ORDER BY r.timestamp DESC LIMIT 1) AS risk_label,
       (SELECT r.risk_score FROM risk_assessment r
         WHERE r.node_id = s.node_id AND r.timestamp <= s.timestamp
         ORDER BY r.timestamp DESC LIMIT 1) AS risk_score
FROM sensor_data s
ORDER BY s.timestamp, s.node_id
"""


def ekspor_csv():
    folder = os.path.dirname(CSV_PATH)
    if folder:
        os.makedirs(folder, exist_ok=True)
    conn = sqlite3.connect(DB_PATH, timeout=30)
    tmp = CSV_PATH + ".tmp"
    try:
        cur = conn.execute(SQL_EXPORT)
        n = 0
        with open(tmp, "w", newline="", encoding="utf-8-sig") as f:
            w = csv.writer(f)
            w.writerow([d[0] for d in cur.description])
            for row in cur:
                w.writerow(row)
                n += 1
        os.replace(tmp, CSV_PATH)   # atomik: Power BI tidak pernah membaca file setengah jadi
        log.info("CSV diekspor | %d baris -> %s", n, CSV_PATH)
    except PermissionError:
        log.warning("CSV sedang dibuka aplikasi lain (mis. Power BI/Excel); ekspor dicoba lagi nanti.")
    except sqlite3.Error as e:
        log.error("Gagal ekspor CSV: %s", e)
    finally:
        conn.close()


def csv_worker():
    while not stop_event.wait(CSV_FLUSH_SECONDS):
        ekspor_csv()


# ==========================================================================
# MQTT
# ==========================================================================
def bangun_rekaman(payload):
    """Validasi paket MQTT; kembalikan dict rekaman (tanpa cuaca) atau lempar ValueError."""
    if not isinstance(payload, dict):
        raise ValueError("payload bukan objek JSON")
    wajib = ["timestamp", "node_id", "lokasi", "komoditas"] + PARAM_SENSOR
    hilang = [k for k in wajib if k not in payload]
    if hilang:
        raise ValueError(f"field hilang: {hilang}")
    if payload["node_id"] not in NODE_ORDER:
        raise ValueError(f"node_id tidak dikenal: {payload['node_id']!r}")
    rec = {k: str(payload[k]) for k in ["timestamp", "node_id", "lokasi", "komoditas"]}
    for k in PARAM_SENSOR:
        v = _angka(payload[k])
        if v is None:
            raise ValueError(f"nilai {k} tidak valid: {payload[k]!r}")
        rec[k] = v
    return rec


def on_connect(client, userdata, flags, reason_code, properties):
    if reason_code.is_failure:
        log.error("MQTT gagal terhubung: %s", reason_code)
        return
    topik = f"{MQTT_TOPIC_PREFIX}/+"
    client.subscribe(topik, qos=0)    # subscribe di sini agar otomatis pulih setelah reconnect
    log.info("MQTT terhubung ke %s:%s | subscribe %s", MQTT_BROKER, MQTT_PORT, topik)


def on_disconnect(client, userdata, disconnect_flags, reason_code, properties):
    if not stop_event.is_set():
        log.warning("MQTT terputus (%s); paho akan menyambung ulang otomatis.", reason_code)


def on_message(client, userdata, msg):
    """Dipanggil di thread jaringan paho: kerjaannya harus ringan (tanpa I/O lambat)."""
    try:
        rec = bangun_rekaman(json.loads(msg.payload.decode("utf-8")))
    except (ValueError, UnicodeDecodeError) as e:   # JSONDecodeError turunan ValueError
        log.warning("Paket MQTT dibuang (%s): %r", e, msg.payload[:80])
        return
    rec.update(weather.ambil())                      # gabung dengan cuaca makro terbaru
    with latest_lock:
        latest[rec["node_id"]] = rec
    try:
        write_queue.put_nowait(("sensor", rec))      # tidak pernah memblokir thread MQTT
    except queue.Full:
        log.warning("Antrean tulis penuh, paket %s dibuang", rec["node_id"])
        return
    log.info("MQTT diterima | %s | %s | suhu=%.1f C | RH=%.1f %% | tanah=%.1f %% | cahaya=%d lux",
             msg.topic, rec["timestamp"], rec["suhu_udara_c"], rec["kelembapan_udara_pct"],
             rec["kelembapan_tanah_pct"], rec["intensitas_cahaya_lux"])


# ==========================================================================
# KLASIFIKASI RISIKO (zero-shot NLI)
# ==========================================================================
def fmt_id(nilai, desimal=0):
    """Format angka gaya Indonesia: 18000 -> '18.000', 24.2 -> '24,2'."""
    s = f"{nilai:,.{desimal}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


def bangun_premis(rec):
    """Deskripsi kontekstual dari ketujuh parameter (parameter cuaca None dilewati)."""
    bagian = [
        f"suhu udara {fmt_id(rec['suhu_udara_c'], 1)} derajat Celsius",
        f"kelembapan udara {fmt_id(rec['kelembapan_udara_pct'], 0)} persen",
        f"kelembapan tanah {fmt_id(rec['kelembapan_tanah_pct'], 0)} persen",
        f"intensitas cahaya {fmt_id(rec['intensitas_cahaya_lux'], 0)} lux",
    ]
    if rec.get("curah_hujan_mm") is not None:
        bagian.append(f"curah hujan {fmt_id(rec['curah_hujan_mm'], 1)} mm")
    if rec.get("kecepatan_angin_kmh") is not None:
        bagian.append(f"kecepatan angin {fmt_id(rec['kecepatan_angin_kmh'], 0)} km/jam")
    if rec.get("tekanan_udara_hpa") is not None:
        bagian.append(f"tekanan udara {fmt_id(rec['tekanan_udara_hpa'], 0)} hPa")
    teks = ", ".join(bagian)
    # Konteks lahan (komoditas & lokasi) membantu model; ini bukan variabel baru.
    return f"Pada lahan {rec['komoditas']} di {rec['lokasi']}: {teks[0].upper() + teks[1:]}."


def muat_model():
    """Muat pipeline zero-shot; GPU bila ada, jika tidak fallback CPU dengan peringatan."""
    import torch
    from transformers import pipeline

    if torch.cuda.is_available():
        device = 0
        log.info("GPU terdeteksi: %s", torch.cuda.get_device_name(0))
    else:
        device = -1
        log.warning("GPU CUDA tidak ditemukan -> inferensi memakai CPU (lebih lambat). "
                    "Untuk CPU, pertimbangkan MODEL_NAME yang lebih kecil di .env.")
    log.info("Memuat model %s (unduhan pertama bisa beberapa menit)...", MODEL_NAME)
    t0 = time.monotonic()
    clf = pipeline("zero-shot-classification", model=MODEL_NAME, device=device)
    log.info("Model siap dalam %.1f detik", time.monotonic() - t0)
    return clf


def klasifikasi(clf, daftar_rec):
    """Klasifikasikan banyak rekaman sekaligus. Kembalikan list (label, skor, peta_skor)."""
    premis = [bangun_premis(r) for r in daftar_rec]
    keluar = clf(premis, candidate_labels=CANDIDATE_LABELS,
                 hypothesis_template=HYPOTHESIS_TEMPLATE, multi_label=False)
    if isinstance(keluar, dict):
        keluar = [keluar]
    hasil = []
    for k in keluar:
        peta = dict(zip(k["labels"], k["scores"]))   # urut menurun dari pipeline
        label_top, skor_top = k["labels"][0], float(k["scores"][0])
        label = label_top if skor_top >= CONFIDENCE_THRESHOLD else LOW_CONF_FALLBACK_LABEL
        hasil.append((label, skor_top, peta))
    return hasil


def inference_worker():
    try:
        clf = muat_model()
    except Exception as e:
        log.error("Model gagal dimuat (%s). Pengumpulan data tetap jalan, klasifikasi dinonaktifkan.", e)
        return
    terakhir = {}              # node_id -> timestamp sampel yang sudah diklasifikasi
    jeda = 5                   # siklus pertama segera setelah ada data
    while not stop_event.wait(jeda):
        jeda = INFERENCE_INTERVAL_SECONDS
        with latest_lock:
            snap = dict(latest)
        daftar = [snap[n] for n in NODE_ORDER
                  if n in snap and terakhir.get(n) != snap[n]["timestamp"]]
        if not daftar:
            continue
        t0 = time.monotonic()
        try:
            hasil = klasifikasi(clf, daftar)
        except Exception:
            log.exception("Inferensi gagal pada siklus ini")
            continue
        for rec, (label, skor, peta) in zip(daftar, hasil):
            terakhir[rec["node_id"]] = rec["timestamp"]
            risiko = {"timestamp": rec["timestamp"], "node_id": rec["node_id"],
                      "lokasi": rec["lokasi"], "komoditas": rec["komoditas"],
                      "risk_label": label, "risk_score": round(skor, 4)}
            try:
                write_queue.put_nowait(("risk", risiko))
            except queue.Full:
                log.warning("Antrean tulis penuh, hasil risiko %s dibuang", rec["node_id"])
            ket = " (di bawah ambang -> fallback)" if skor < CONFIDENCE_THRESHOLD else ""
            log.info("RISIKO %s | skor R/S/T = %.3f / %.3f / %.3f | terpilih: %s (%.3f)%s",
                     rec["node_id"], peta["Risiko Rendah"], peta["Risiko Sedang"],
                     peta["Risiko Tinggi"], label, skor, ket)
        log.info("Inferensi %d node selesai dalam %.1f detik", len(daftar), time.monotonic() - t0)


# ==========================================================================
# PROGRAM UTAMA
# ==========================================================================
def main():
    logging.basicConfig(level=getattr(logging, LOG_LEVEL.upper(), logging.INFO),
                        format="%(asctime)s | %(levelname)-7s | %(message)s", datefmt="%H:%M:%S")
    init_db()

    def minta_berhenti(signum, frame):
        if not stop_event.is_set():
            log.info("Sinyal berhenti diterima, mematikan dengan rapi...")
            stop_event.set()

    signal.signal(signal.SIGINT, minta_berhenti)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, minta_berhenti)

    t_cuaca = threading.Thread(target=weather_worker, name="cuaca", daemon=True)
    t_tulis = threading.Thread(target=writer_worker, name="penulis", daemon=True)
    t_ai = threading.Thread(target=inference_worker, name="inferensi", daemon=True)
    t_csv = threading.Thread(target=csv_worker, name="csv", daemon=True)
    t_tulis.start()
    t_cuaca.start()
    weather_first_try.wait(timeout=20)     # beri kesempatan cuaca pertama sebelum data MQTT masuk
    t_ai.start()
    t_csv.start()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"collector-hortikultura-{uuid.uuid4().hex[:8]}")
    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.on_message = on_message
    client.reconnect_delay_set(min_delay=1, max_delay=30)
    try:
        client.connect(MQTT_BROKER, MQTT_PORT, keepalive=30)
    except OSError as e:
        log.error("Tidak bisa menghubungi broker %s:%s -> %s", MQTT_BROKER, MQTT_PORT, e)
        stop_event.set()
    else:
        client.loop_start()
        log.info("Collector berjalan. Tekan Ctrl+C untuk berhenti.")

    while not stop_event.wait(0.5):
        pass

    # ---- Graceful shutdown (urutan penting) ----
    try:
        client.disconnect()
        client.loop_stop()
    except Exception:
        pass
    t_cuaca.join(timeout=5)
    t_ai.join(timeout=60)                  # beri waktu menyelesaikan batch inferensi berjalan
    write_queue.put(None)                  # sentinel: writer menguras antrean lalu berhenti
    t_tulis.join(timeout=30)
    t_csv.join(timeout=5)
    ekspor_csv()                           # ekspor terakhir setelah semua data tersimpan
    log.info("Collector berhenti.")


if __name__ == "__main__":
    main()
