"""S3'teki ham log dosyalarında kusurlu kayıtları sayar (Z10, Adım 6.5).

Yerel pilotun `pilot_veri.kusur_say` kurallarının aynısıdır: JSON anahtarının hiç olmaması
"eksik alan", açık `null` "boş değer", yalnız boşluktan oluşan metin "boş metin" sayılır.
Birebir aynı satır "tekrar" sayılır. Ayrıca gün başına dosya sayısı ve boyutu yazılır (Z4).

    docker compose exec -T araclar python analiz/kalite_s3.py --cikti kanit/toplu-3m/veri-kalitesi.csv
"""
import argparse
import csv
import hashlib
import json
import sys
from collections import Counter
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "araclar"))
from ortak import s3  # noqa: E402

ALANLAR = ("olay_zamani", "ip", "yontem", "yol", "durum", "bayt", "sure_ms", "ajan")
KUSURLAR = ("eksik_alan", "null_deger", "bos_metin")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--kova", default="ham")
    p.add_argument("--onek", default="log/")
    p.add_argument("--cikti", type=Path, required=True, help="veri-kalitesi.csv yolu")
    a = p.parse_args()

    istemci = s3()
    ozet = Counter()
    alan_sayilari = {alan: Counter() for alan in ALANLAR}
    gorulen = set()
    dosyalar = []
    for sayfa in istemci.get_paginator("list_objects_v2").paginate(Bucket=a.kova, Prefix=a.onek):
        for nesne in sayfa.get("Contents", []):
            if not nesne["Key"].endswith(".jsonl"):
                continue
            dosyalar.append({"anahtar": nesne["Key"], "bayt": nesne["Size"]})
            govde = istemci.get_object(Bucket=a.kova, Key=nesne["Key"])["Body"]
            for satir in govde.iter_lines():
                if not satir.strip():
                    continue
                ozet["ham_satir"] += 1
                ozet_anahtari = hashlib.blake2b(satir, digest_size=16).digest()
                if ozet_anahtari in gorulen:
                    ozet["ayni_json_tekrari"] += 1
                gorulen.add(ozet_anahtari)

                kayit = json.loads(satir)
                kusurlar = set()
                for alan, sayilar in alan_sayilari.items():
                    if alan not in kayit:
                        kusur = "eksik_alan"
                    elif kayit[alan] is None:
                        kusur = "null_deger"
                    elif isinstance(kayit[alan], str) and not kayit[alan].strip():
                        kusur = "bos_metin"
                    else:
                        continue
                    sayilar[kusur] += 1
                    kusurlar.add(kusur)
                ozet.update(kusurlar)
                if kusurlar:
                    ozet["eksik_null_veya_bos"] += 1

    if not ozet["ham_satir"]:
        raise SystemExit(f"s3://{a.kova}/{a.onek} altında JSONL bulunamadı. Önce toplu veriyi üretin.")

    a.cikti.parent.mkdir(parents=True, exist_ok=True)
    with a.cikti.open("w", encoding="utf-8", newline="") as akis:
        yazici = csv.writer(akis, lineterminator="\n")
        yazici.writerow(["kapsam", "olcut", "satir"])
        for olcut in ("ham_satir", "ayni_json_tekrari", *KUSURLAR, "eksik_null_veya_bos"):
            yazici.writerow(["tum_kayitlar", olcut, ozet[olcut]])
        for alan, sayilar in alan_sayilari.items():
            for kusur in KUSURLAR:
                yazici.writerow([alan, kusur, sayilar[kusur]])

    sonuc = {
        "ham_satir": ozet["ham_satir"],
        "ayni_json_tekrari": ozet["ayni_json_tekrari"],
        "eksik_alan": ozet["eksik_alan"],
        "null_deger": ozet["null_deger"],
        "bos_metin": ozet["bos_metin"],
        "eksik_null_veya_bos": ozet["eksik_null_veya_bos"],
        "ham_dosya": len(dosyalar),
        "ham_bayt": sum(d["bayt"] for d in dosyalar),
        "ortalama_dosya_bayt": round(sum(d["bayt"] for d in dosyalar) / len(dosyalar)),
        "gun": len({d["anahtar"].split("/")[1] for d in dosyalar if "/" in d["anahtar"]}),
    }
    print(f"Kalite: {ozet['ham_satir']} satır · {ozet['ayni_json_tekrari']} tekrar · "
          f"{ozet['eksik_null_veya_bos']} kusurlu · {len(dosyalar)} dosya")
    print("SONUC_JSON " + json.dumps(sonuc, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
