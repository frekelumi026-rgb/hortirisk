#!/usr/bin/env python3
# -*- coding: utf-8 -*-


import argparse
import json
import math
import os
import random
import sys
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone

import paho.mqtt.client as mqtt
from dotenv import load_dotenv

try:
    from zoneinfo import ZoneInfo
    TZ = ZoneInfo("Asia/Makkasar")
except Exception:
    TZ = timezone(timedelta(hours=8), "WITA")

load_dotenv()

NODES = [
    {"node_id": "NODE-01", "lokasi": "Rurukan",    "komoditas": "kentang"},
    {"node_id": "NODE-02", "lokasi": "Kakaskasen", "komoditas": "bunga krisan"},
    {"node_id": "NODE-03", "lokasi": "Tara-Tara",  "komoditas": "cabai"},
    {"node_id": "NODE-04", "lokasi": "Modoinding", "komoditas": "kubis"},
    {"node_id": "NODE-05", "lokasi": "Woloan",     "komoditas": "tomat"},
    {"node_id": "NODE-06", "lokasi": "Kinilow",    "komoditas": "bunga krisan"},
    {"node_id": "NODE-07", "lokasi": "Kayawu",     "komoditas": "bawang daun"},
    {"node_id": "NODE-08", "lokasi": "Tompaso",    "komoditas": "sawi"},
]


def clamp(x, lo, hi):
    return max(lo, min(hi, x))


class NodeSimulator:
    """Menghasilkan pembacaan sensor realistis untuk satu node lahan."""

    def __init__(self, node, indeks):
        self.node = node
        seed = 1000 + indeks * 17          # seed tetap -> karakter tiap node konsisten
        r = random.Random(seed)
        self.rng = random.Random(seed + 1)
        # Offset tetap per node = variasi halus antar-lahan
        self.off_suhu = r.uniform(-1.5, 1.5)
        self.off_rh = r.uniform(-4.0, 4.0)
        self.off_tanah = r.uniform(-8.0, 8.0)
        self.skala_lux = r.uniform(0.85, 1.05)
        self.fase = r.uniform(0.0, 0.03)   # pergeseran fase kecil (maks ~3% siklus)
        # Keadaan derau AR(1) (derau berkorelasi -> kurva halus, bukan loncat-loncat)
        self.derau = {"suhu": 0.0, "rh": 0.0, "tanah": 0.0, "lux": 0.0}

    def _derau(self, kunci, sigma):
        self.derau[kunci] = 0.9 * self.derau[kunci] + self.rng.gauss(0.0, sigma)
        return self.derau[kunci]

    def baca(self, t_epoch, periode):
        """Hitung satu pembacaan. `periode` = lama 1 hari simulasi (detik)."""
        frac = ((t_epoch / periode) + self.fase) % 1.0
        siang = (1.0 - math.cos(2.0 * math.pi * frac)) / 2.0   # 0 (malam) .. 1 (siang)

        suhu = 17.5 + 8.5 * siang + self.off_suhu + self._derau("suhu", 0.15)
        rh = 90.0 - 25.0 * siang + self.off_rh + self._derau("rh", 0.40)
        tanah = (62.0 + 6.0 * math.sin(2.0 * math.pi * t_epoch / (periode * 6.0))
                 + self.off_tanah + self._derau("tanah", 0.10))
        lux = (5000.0 + 55000.0 * (siang ** 1.3) * self.skala_lux
               * (1.0 + self._derau("lux", 0.02)))

        return {
            "suhu_udara_c": round(clamp(suhu, 16.0, 28.0), 1),
            "kelembapan_udara_pct": round(clamp(rh, 60.0, 95.0), 1),
            "kelembapan_tanah_pct": round(clamp(tanah, 40.0, 85.0), 1),
            "intensitas_cahaya_lux": int(round(clamp(lux, 5000.0, 60000.0))),
        }


def buat_payload(sim, t_epoch, periode):
    """Susun payload JSON sesuai spesifikasi."""
    waktu = datetime.fromtimestamp(t_epoch, tz=TZ).isoformat(timespec="seconds")
    payload = {
        "timestamp": waktu,
        "node_id": sim.node["node_id"],
        "lokasi": sim.node["lokasi"],
        "komoditas": sim.node["komoditas"],
    }
    payload.update(sim.baca(t_epoch, periode))
    return payload


def main():
    ap = argparse.ArgumentParser(description="Simulator IoT 8 node hortikultura (MQTT)")
    ap.add_argument("--broker", default=os.getenv("MQTT_BROKER", "broker.hivemq.com"))
    ap.add_argument("--port", type=int, default=int(os.getenv("MQTT_PORT", "1883")))
    ap.add_argument("--prefix", default=os.getenv("MQTT_TOPIC_PREFIX", "hortikultura/mikroklimat"),
                    help="Awalan topik; topik akhir = <prefix>/<node_id>")
    ap.add_argument("--interval", type=float, default=1.0, help="Jeda publish (detik)")
    ap.add_argument("--period", type=float, default=1800.0,
                    help="Lama 1 hari simulasi dalam detik (default 1800 = 30 menit)")
    ap.add_argument("--count", type=int, default=0,
                    help="Jumlah putaran lalu berhenti (0 = tanpa batas)")
    args = ap.parse_args()

    terhubung = threading.Event()

    # paho-mqtt 2.x
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2,
                         client_id=f"sim-hortikultura-{uuid.uuid4().hex[:8]}")

    def on_connect(cl, userdata, flags, reason_code, properties):
        if reason_code.is_failure:
            print(f"[MQTT] Gagal terhubung: {reason_code}", file=sys.stderr)
        else:
            print(f"[MQTT] Terhubung ke {args.broker}:{args.port}")
            terhubung.set()

    def on_disconnect(cl, userdata, disconnect_flags, reason_code, properties):
        terhubung.clear()
        print(f"[MQTT] Terputus ({reason_code}); mencoba menyambung ulang...")

    client.on_connect = on_connect
    client.on_disconnect = on_disconnect
    client.reconnect_delay_set(min_delay=1, max_delay=30)

    try:
        client.connect(args.broker, args.port, keepalive=30)
    except OSError as e:
        print(f"[MQTT] Tidak bisa menghubungi {args.broker}:{args.port} -> {e}", file=sys.stderr)
        sys.exit(1)
    client.loop_start()   # thread jaringan paho (kirim/terima + reconnect otomatis)

    if not terhubung.wait(timeout=15):
        print("[MQTT] Timeout menunggu koneksi broker.", file=sys.stderr)
        client.loop_stop()
        sys.exit(1)

    sims = [NodeSimulator(n, i) for i, n in enumerate(NODES)]
    print(f"Simulator berjalan: {len(sims)} node, interval {args.interval} detik, "
          f"topik {args.prefix}/<node_id>. Tekan Ctrl+C untuk berhenti.")

    putaran = 0
    jadwal = time.monotonic()
    try:
        while args.count == 0 or putaran < args.count:
            t = time.time()
            if terhubung.is_set():
                for sim in sims:
                    payload = buat_payload(sim, t, args.period)
                    topik = f"{args.prefix}/{payload['node_id']}"
                    info = client.publish(topik, json.dumps(payload, ensure_ascii=False), qos=0)
                    status = "OK" if info.rc == mqtt.MQTT_ERR_SUCCESS else f"GAGAL rc={info.rc}"
                    print(f"[PUB {status}] {topik} -> {json.dumps(payload, ensure_ascii=False)}")
            else:
                print("[MQTT] Belum terhubung, putaran ini dilewati.")
            putaran += 1
            jadwal += args.interval
            jeda = jadwal - time.monotonic()
            if jeda > 0:
                time.sleep(jeda)
            else:
                jadwal = time.monotonic()
    except KeyboardInterrupt:
        print("\nCtrl+C diterima, menghentikan simulator...")
    finally:
        client.disconnect()
        client.loop_stop()
        print("Simulator berhenti.")


if __name__ == "__main__":
    main()
