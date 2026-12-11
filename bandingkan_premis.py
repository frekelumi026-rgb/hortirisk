#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
bandingkan_premis.py
====================
Uji pembanding (ablation) untuk mengecek apakah bahasa premis memengaruhi
tingkat keyakinan (confidence) model zero-shot NLI.

Dua kelompok perlakuan, DATA dan MODEL SAMA PERSIS:

  Arm A  : premis Bahasa Indonesia + hipotesis Indonesia + label Indonesia
           (persis seperti data_collector_ai.py saat ini)
  Arm B  : premis Bahasa Inggris  + hipotesis Inggris  + label Inggris

Yang dibandingkan BUKAN "label mana yang benar", melainkan OUTPUT CONFIDENCE:
  - skor ketiga label,
  - skor teratas,
  - margin = skor teratas - skor label kedua (seberapa tegas model membedakan),
  - jumlah fallback pada ambang 0,50 dan 0,35.

Catatan penting:
  * Nama kolom seperti suhu_udara_c TIDAK dikirim ke model. Yang dikirim adalah
    kalimat hasil bangun_premis(). Karena itu yang diubah adalah TEKS kalimat,
    bukan nama variabel.
  * Terjemahan di Arm B dibuat manual dan bersifat dokumenter. Skor zero-shot
    tidak terkalibrasi sebagai probabilitas, jadi skor naik TIDAK bermakna
    prediksi lebih benar.
  * Skrip ini hanya membaca DB; TIDAK menimpa hortikultura.db / .csv.

Cara pakai (di device yang sudah punya model & library):
    python bandingkan_premis.py
    python bandingkan_premis.py --db hortikultura.db --out bandingkan_premis.csv
    python bandingkan_premis.py --model MoritzLaurer/DeBERTa-v3-base-mnli-fever-anli
    python bandingkan_premis.py --device cpu --limit 8

Keluaran: tabel di layar + berkas CSV (utf-8-sig, enak dibuka di Excel).
"""

import argparse
import csv
import os
import sqlite3
import sys
import time

# --------------------------------------------------------------------------
# Konfigurasi model (sama seperti data_collector_ai.py)
# --------------------------------------------------------------------------
MODEL_DEFAULT = "MoritzLaurer/DeBERTa-v3-large-mnli-fever-anli-ling-wanli"

LABELS_ID = ["Risiko Rendah", "Risiko Sedang", "Risiko Tinggi"]
TEMPLATE_ID = "Kondisi lingkungan ini menandakan {}."
FALLBACK_ID = "Risiko Sedang"

LABELS_EN = ["low risk", "moderate risk", "high risk"]
TEMPLATE_EN = "This environmental condition indicates {}."
FALLBACK_EN = "moderate risk"

AMBANG_UTAMA = 0.50
AMBANG_SENSITIVITAS = 0.35

PARAM = ["suhu_udara_c", "kelembapan_udara_pct", "kelembapan_tanah_pct",
         "intensitas_cahaya_lux", "curah_hujan_mm", "kecepatan_angin_kmh",
         "tekanan_udara_hpa"]

KOMODITAS_EN = {
    "kentang": "potato",
    "bunga krisan": "chrysanthemum",
    "cabai": "chili pepper",
    "kubis": "cabbage",
    "tomat": "tomato",
    "bawang daun": "spring onion",
    "sawi": "mustard greens",
}

KOLOM_CSV = [
    "node_id", "lokasi", "komoditas", "timestamp", "db_risk_score",
    "A_skor_rendah", "A_skor_sedang", "A_skor_tinggi",
    "A_teratas", "A_margin", "A_label_050", "A_label_035",
    "A_fallback_050", "A_fallback_035",
    "B_skor_low", "B_skor_moderate", "B_skor_high",
    "B_teratas", "B_margin", "B_label_050", "B_label_035",
    "B_fallback_050", "B_fallback_035",
    "delta_margin_B_minus_A", "selisih_A_vs_db",
]


# --------------------------------------------------------------------------
# Format angka: persis seperti data_collector_ai.py untuk Arm A
# --------------------------------------------------------------------------
def fmt_id(nilai, desimal=0):
    """Format gaya Indonesia: 18000 -> '18.000', 24.2 -> '24,2'."""
    s = f"{nilai:,.{desimal}f}"
    return s.replace(",", "_").replace(".", ",").replace("_", ".")


def fmt_en(nilai, desimal=0):
    """Format gaya Inggris: 5368 -> '5368', 24.2 -> '24.2'."""
    return f"{nilai:.{desimal}f}"


# --------------------------------------------------------------------------
# Pembentuk premis
# --------------------------------------------------------------------------
def bangun_premis_id(rec):
    """Salinan persis bangun_premis() pada data_collector_ai.py baris 407-423."""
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
    return f"Pada lahan {rec['komoditas']} di {rec['lokasi']}: {teks[0].upper() + teks[1:]}."


def bangun_premis_en(rec):
    """Versi Inggris: kalimat, satuan, dan format angka ikut diubah."""
    komo = KOMODITAS_EN.get(rec["komoditas"], rec["komoditas"])
    bagian = [
        f"air temperature {fmt_en(rec['suhu_udara_c'], 1)} degrees Celsius",
        f"relative humidity {fmt_en(rec['kelembapan_udara_pct'], 0)} percent",
        f"soil moisture {fmt_en(rec['kelembapan_tanah_pct'], 0)} percent",
        f"light intensity {fmt_en(rec['intensitas_cahaya_lux'], 0)} lux",
    ]
    if rec.get("curah_hujan_mm") is not None:
        bagian.append(f"precipitation {fmt_en(rec['curah_hujan_mm'], 1)} mm")
    if rec.get("kecepatan_angin_kmh") is not None:
        bagian.append(f"wind speed {fmt_en(rec['kecepatan_angin_kmh'], 0)} km/h")
    if rec.get("tekanan_udara_hpa") is not None:
        bagian.append(f"air pressure {fmt_en(rec['tekanan_udara_hpa'], 0)} hPa")
    teks = ", ".join(bagian)
    return f"On a {komo} field in {rec['lokasi']}: {teks[0].upper() + teks[1:]}."


# --------------------------------------------------------------------------
# Pembacaan data
# --------------------------------------------------------------------------
def cari_db(arg):
    if arg:
        return arg
    folder = os.path.dirname(os.path.abspath(__file__))
    for kandidat in (os.path.join(folder, "hortikultura.db"),
                     os.path.join(folder, "data", "hortikultura.db")):
        if os.path.exists(kandidat):
            return kandidat
    raise SystemExit("Database tidak ditemukan. Gunakan --db <path ke hortikultura.db>")


def ambil_data(db_path, limit):
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        risiko = conn.execute(
            "SELECT timestamp, node_id, lokasi, komoditas, risk_score "
            "FROM risk_assessment ORDER BY node_id, timestamp, id"
        ).fetchall()
        if limit and limit > 0:
            risiko = risiko[:limit]
        hasil = []
        for r in risiko:
            sensor = conn.execute(
                "SELECT " + ", ".join(PARAM) + " FROM sensor_data "
                "WHERE node_id = ? AND timestamp <= ? "
                "ORDER BY timestamp DESC LIMIT 1",
                (r["node_id"], r["timestamp"]),
            ).fetchone()
            if sensor is None:
                print(f"PERINGATAN: sensor tidak ditemukan untuk {r['node_id']} "
                      f"pada {r['timestamp']} -> dilewati")
                continue
            rec = {"timestamp": r["timestamp"], "node_id": r["node_id"],
                   "lokasi": r["lokasi"], "komoditas": r["komoditas"],
                   "db_risk_score": r["risk_score"]}
            for k in PARAM:
                rec[k] = sensor[k]
            if any(rec[k] is None for k in PARAM):
                print(f"PERINGATAN: parameter kosong pada {r['node_id']} "
                      f"{r['timestamp']} -> dilewati")
                continue
            hasil.append(rec)
        return hasil
    finally:
        conn.close()


# --------------------------------------------------------------------------
# Inferensi & ringkasan kepercayaan
# --------------------------------------------------------------------------
def jalankan_arm(clf, premis, labels, template, fallback):
    keluar = clf(premis, candidate_labels=labels,
                 hypothesis_template=template, multi_label=False)
    if isinstance(keluar, dict):
        keluar = [keluar]
    hasil = []
    for k in keluar:
        peta = {lab: float(s) for lab, s in zip(k["labels"], k["scores"])}
        skor = [peta[lab] for lab in labels]
        urutan = sorted(range(len(labels)), key=lambda i: skor[i], reverse=True)
        top_i, kedua_i = urutan[0], urutan[1]
        teratas = skor[top_i]
        margin = teratas - skor[kedua_i]
        label_top = labels[top_i]
        hasil.append({
            "skor": skor,
            "teratas": teratas,
            "margin": margin,
            "label_050": label_top if teratas >= AMBANG_UTAMA else fallback,
            "label_035": label_top if teratas >= AMBANG_SENSITIVITAS else fallback,
            "fallback_050": teratas < AMBANG_UTAMA,
            "fallback_035": teratas < AMBANG_SENSITIVITAS,
        })
    return hasil


def rata(values):
    return sum(values) / len(values) if values else 0.0


def tampilkan(baris, ringkasan):
    print("\n" + "=" * 118)
    print("HASIL PEMBANDINGAN CONFIDENCE: PREMIS INDONESIA (A) vs PREMIS INGGRIS (B)")
    print("=" * 118)
    head = (f"{'NODE':<9}{'A_top':>8}{'A_margin':>10}{'A_fb50':>8}{'A_fb35':>8}"
            f"{'B_top':>8}{'B_margin':>10}{'B_fb50':>8}{'B_fb35':>8}{'dMargin':>10}")
    print(head)
    print("-" * 118)
    for b in baris:
        print(f"{b['node_id']:<9}"
              f"{b['A_teratas']:>8.4f}{b['A_margin']:>10.4f}"
              f"{('YA' if b['A_fallback_050'] else 'tidak'):>8}"
              f"{('YA' if b['A_fallback_035'] else 'tidak'):>8}"
              f"{b['B_teratas']:>8.4f}{b['B_margin']:>10.4f}"
              f"{('YA' if b['B_fallback_050'] else 'tidak'):>8}"
              f"{('YA' if b['B_fallback_035'] else 'tidak'):>8}"
              f"{b['delta_margin_B_minus_A']:>+10.4f}")
    print("-" * 118)
    print(f"{'RATA-RATA':<9}{ringkasan['A_top']:>8.4f}{ringkasan['A_margin']:>10.4f}"
          f"{'':>8}{'':>8}{ringkasan['B_top']:>8.4f}{ringkasan['B_margin']:>10.4f}"
          f"{'':>8}{'':>8}{ringkasan['delta_margin']:>+10.4f}")
    print("\nRingkasan:")
    print(f"  Jumlah node                 : {ringkasan['n']}")
    print(f"  Fallback ambang 0,50 - A/B  : {ringkasan['A_fb50']} / {ringkasan['B_fb50']}")
    print(f"  Fallback ambang 0,35 - A/B  : {ringkasan['A_fb35']} / {ringkasan['B_fb35']}")
    print(f"  Margin B > A                : {ringkasan['menang']} dari {ringkasan['n']} node")
    print("  fb50/fb35 = YA artinya skor teratas di bawah ambang -> label fallback dipakai.")
    print("  dMargin = margin B - margin A; positif berarti Arm B lebih tegas.")


def buat_ringkasan(baris):
    return {
        "n": len(baris),
        "A_top": rata([b["A_teratas"] for b in baris]),
        "B_top": rata([b["B_teratas"] for b in baris]),
        "A_margin": rata([b["A_margin"] for b in baris]),
        "B_margin": rata([b["B_margin"] for b in baris]),
        "delta_margin": rata([b["delta_margin_B_minus_A"] for b in baris]),
        "A_fb50": sum(1 for b in baris if b["A_fallback_050"]),
        "B_fb50": sum(1 for b in baris if b["B_fallback_050"]),
        "A_fb35": sum(1 for b in baris if b["A_fallback_035"]),
        "B_fb35": sum(1 for b in baris if b["B_fallback_035"]),
        "menang": sum(1 for b in baris if b["delta_margin_B_minus_A"] > 0),
    }


def simpan_csv(path, baris):
    with open(path, "w", newline="", encoding="utf-8-sig") as f:
        w = csv.DictWriter(f, fieldnames=KOLOM_CSV)
        w.writeheader()
        for b in baris:
            w.writerow({k: b.get(k, "") for k in KOLOM_CSV})
    print(f"\nCSV tersimpan: {path}")


# --------------------------------------------------------------------------
# Program utama
# --------------------------------------------------------------------------
def main():
    ap = argparse.ArgumentParser(description="Pembanding confidence premis ID vs EN")
    ap.add_argument("--db", default=None, help="Path hortikultura.db (default: cari otomatis)")
    ap.add_argument("--out", default=None, help="Path CSV keluaran")
    ap.add_argument("--model", default=os.getenv("MODEL_NAME", MODEL_DEFAULT))
    ap.add_argument("--device", default=None, choices=["auto", "cpu", "cuda"],
                    help="auto = GPU bila ada, otherwise CPU")
    ap.add_argument("--limit", type=int, default=0, help="Batasi jumlah baris risiko (0 = semua)")
    args = ap.parse_args()

    db_path = cari_db(args.db)
    folder = os.path.dirname(os.path.abspath(__file__))
    out_path = args.out or os.path.join(folder, "bandingkan_premis.csv")

    data = ambil_data(db_path, args.limit)
    if not data:
        raise SystemExit("Tidak ada baris risk_assessment yang bisa dibandingkan.")
    print(f"Database : {db_path}")
    print(f"Baris risiko dibandingkan : {len(data)}")
    print("Contoh premis Arm A :", bangun_premis_id(data[0]))
    print("Contoh premis Arm B :", bangun_premis_en(data[0]))

    try:
        import torch
        from transformers import pipeline
    except ImportError as e:
        raise SystemExit(f"Library belum terpasang: {e}. "
                         "Jalankan: pip install torch transformers")

    if args.device == "cpu" or (args.device is None and not torch.cuda.is_available()):
        device = -1
        print("Perangkat: CPU")
    elif args.device == "cuda" or torch.cuda.is_available():
        device = 0
        print(f"Perangkat: GPU ({torch.cuda.get_device_name(0)})")
    else:
        device = -1

    print(f"Memuat model {args.model} ...")
    t0 = time.monotonic()
    try:
        clf = pipeline("zero-shot-classification", model=args.model, device=device)
    except Exception as e:
        raise SystemExit(f"Model gagal dimuat: {e}")
    print(f"Model siap dalam {time.monotonic() - t0:.1f} detik.")

    premis_a = [bangun_premis_id(r) for r in data]
    premis_b = [bangun_premis_en(r) for r in data]
    print("Menjalankan inferensi Arm A ...")
    a = jalankan_arm(clf, premis_a, LABELS_ID, TEMPLATE_ID, FALLBACK_ID)
    print("Menjalankan inferensi Arm B ...")
    b = jalankan_arm(clf, premis_b, LABELS_EN, TEMPLATE_EN, FALLBACK_EN)

    baris = []
    for rec, x, y in zip(data, a, b):
        baris.append({
            "node_id": rec["node_id"],
            "lokasi": rec["lokasi"],
            "komoditas": rec["komoditas"],
            "timestamp": rec["timestamp"],
            "db_risk_score": rec["db_risk_score"],
            "A_skor_rendah": x["skor"][0],
            "A_skor_sedang": x["skor"][1],
            "A_skor_tinggi": x["skor"][2],
            "A_teratas": x["teratas"],
            "A_margin": x["margin"],
            "A_label_050": x["label_050"],
            "A_label_035": x["label_035"],
            "A_fallback_050": x["fallback_050"],
            "A_fallback_035": x["fallback_035"],
            "B_skor_low": y["skor"][0],
            "B_skor_moderate": y["skor"][1],
            "B_skor_high": y["skor"][2],
            "B_teratas": y["teratas"],
            "B_margin": y["margin"],
            "B_label_050": y["label_050"],
            "B_label_035": y["label_035"],
            "B_fallback_050": y["fallback_050"],
            "B_fallback_035": y["fallback_035"],
            "delta_margin_B_minus_A": y["margin"] - x["margin"],
            "selisih_A_vs_db": x["teratas"] - float(rec["db_risk_score"]),
        })

    tampilkan(baris, buat_ringkasan(baris))
    simpan_csv(out_path, baris)
    print("\nCatatan: selisih_A_vs_db seharusnya ≈ 0. Jika tidak, premis yang "
          "dibangun ulang tidak sama dengan premis saat collector berjalan.")
    print("Selesai.")


if __name__ == "__main__":
    main()
