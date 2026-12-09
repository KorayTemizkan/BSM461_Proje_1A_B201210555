#!/usr/bin/env python3
"""Rapordaki sayıları kanit/olcumler.csv ile karşılaştırır (yönerge Adım 16.5).

    python deneyler/sayi_kontrol.py            # ölçüm tablosunda bulunamayan sayılar
    python deneyler/sayi_kontrol.py --hepsi    # bulunanlar da, eşleştikleri satırla

Raporun her sayısını olcumler.csv'nin `deger` sütununda arar: aynı değer, raporda yazıldığı
yuvarlamayla. Yalnız birime uygun dönüşümler denenir: `bayt` satırı KB/MB/GB/MiB olarak, `ms`
satırı saniye olarak, `s` satırı ms/dakika olarak yazılmış olabilir; sayıdan sonra gelen "bin",
"milyon", "milyar" de hesaba katılır. 100'den küçük tam sayılar (8 bölüm, 5 s, 14 görev…) bir
değerle kolayca rastlantısal eşleştiği için ayrı listelenir: onları gözle geçin.
Kod (`…`), bağlantı adresleri, sürüm numaraları, tarih ve saatler, başlıklar, bölüm/tablo/şekil
numaraları, ⟪…⟫ alanları, Ek A (veri sözlüğü) ve Kaynakça sayılmaz.

`tur` sütunu `geçersiz` olan satırlarla eşleşen sayılar ayrıca gösterilir: rapor onları
geçerli bir sonuç gibi anmamalıdır.

Liste bir kontrol listesidir, her satırı hata değildir. Her biri için karar verin:
  ölçüm ama tabloda yok   → olcumler.csv'ye kaynak dosyasıyla bir satır ekleyin (tur: ölçüm)
  hesap                   → girdileri tabloda mı? Hesabı da satır olarak ekleyin (tur: hesap)
  yapılandırma / tanım    → 8 bölüm, 5 s tetik, 500–599 gibi; bir şey gerekmez
  kaynağı yok             → raporu düzeltin ya da sayıyı çıkarın
Yalnız Python standart kitaplığı gerekir; kit kapsayıcısında da çalışır:
    docker compose exec -T araclar python deneyler/sayi_kontrol.py
"""
import argparse
import csv
import re
import sys
from pathlib import Path

KOK = Path(__file__).resolve().parent.parent
AYLAR = "Ocak|Şubat|Mart|Nisan|Mayıs|Haziran|Temmuz|Ağustos|Eylül|Ekim|Kasım|Aralık"

# Sayı sayılmayacak parçalar: önce bunlar metinden silinir (yerine boşluk konur, sütunlar kaymaz).
SIL = [
    re.compile(r"`[^`\n]*`"),                                           # satır içi kod
    re.compile(r"\]\([^)\n]*\)"),                                       # bağlantı adresi
    re.compile(r"https?://\S+"),
    re.compile(r"<!--.*?-->"),
    re.compile(r"⟪[^⟫\n]*⟫"),
    re.compile(rf"\b\d{{1,2}}(?:\s*[–-]\s*\d{{1,2}})?\s+(?:{AYLAR})(?:[’']\w+)?(?:\s+\d{{4}})?"),  # 4 Aralık 2026
    re.compile(rf"(?:{AYLAR})\s+\d{{4}}"),
    re.compile(r"\b\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?)?"),  # ISO tarih
    re.compile(r"\b\d{1,2}[.:]\d{2}(?:\s*[–-]\s*\d{1,2}[.:]\d{2})?(?![\d.,])"),  # saat: 22.00–22.59
    re.compile(r"\b(?:Z|H|Adım|Tablo|Şekil|Bölüm|Deney|Ölçüt|Ek|Slayt)\s?\d+(?:\s*[–-]\s*\d+)?(?:\.\d+)?"),
    re.compile(r"(?<!\w)\d+\.\s*(?:dakika|hafta)"),                     # "7–9. dakika", "12. hafta"
]
SAYI = re.compile(r"(?<![\w.,/\-−])(\d+(?:[.,]\d+)*)(?![\w])")
BINLIK = re.compile(r"^\d{1,3}(?:\.\d{3})+(?:,\d+)?$")
DUZ = re.compile(r"^\d+(?:,\d+)?$")
KELIME = re.compile(r"\s+(bin|milyon|milyar)\b")
OLCEK = {"bin": 1e3, "milyon": 1e6, "milyar": 1e9}


def carpanlar(birim):
    """Tablodaki birimden raporda yazılabilecek birimlere geçiş çarpanları."""
    b = birim.strip()
    if b.startswith("bayt"):
        return (1, 1e-3, 1e-6, 1e-9, 1e-12, 1 / 1024, 1 / 1024 ** 2, 1 / 1024 ** 3)
    if b.startswith("ms"):
        return (1, 1e-3)
    if b == "s" or b.startswith("s "):
        return (1, 1e3, 1 / 60)
    if b.startswith("GB"):
        return (1, 1e-3)
    return (1,)
ATLANAN_BOLUMLER = ("Ek A", "Kaynakça")


def deger_oku(yol):
    degerler = []
    with yol.open(encoding="utf-8", newline="") as akis:
        for satir in csv.DictReader(akis):
            try:
                degerler.append((float(satir["deger"]), satir))
            except (TypeError, ValueError):
                pass
    return degerler


def sayilar(metin):
    """Satırdaki sayılar: (yazıldığı hâl, değer, ondalık hane, sütun)."""
    temiz = metin
    for kalip in SIL:
        temiz = kalip.sub(lambda m: " " * len(m[0]), temiz)
    for m in SAYI.finditer(temiz):
        ham = m[1]
        if BINLIK.match(ham):
            yazi = ham.replace(".", "")
        elif DUZ.match(ham):
            yazi = ham
        else:
            continue                        # 3.5.3 gibi sürüm, IP adresi vb.
        tam, _, kesir = yazi.partition(",")
        kelime = KELIME.match(temiz, m.end())
        olcek = OLCEK[kelime[1]] if kelime else 1
        devam = temiz[m.end():m.end() + 16]
        if devam[:1] in "’'":                      # 8’e, %0’daki: ek, sayıya bitişik yaz
            birim = re.match(r"[’']\w*", devam)[0]
        else:
            ilk = devam.split()[:1]
            birim = (" " + ilk[0].strip(".,;:)’'*|·")) if ilk and re.match(r"\w", ilk[0]) else ""
        yield ham, float(f"{tam}.{kesir}" if kesir else tam), len(kesir), olcek, m.start(), birim


def esles(deger, hane, olcek, tablo):
    """Önce geçerli satırlarda, sonra `geçersiz` işaretli satırlarda arar."""
    for gecersiz in (False, True):
        for v, satir in tablo:
            if (satir.get("tur", "").strip() == "geçersiz") != gecersiz:
                continue
            for k in carpanlar(satir["birim"]):
                if abs(round(v * k / olcek, hane) - deger) < 1e-9:
                    return satir, k
    return None, None


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--rapor", default=str(KOK / "belgeler" / "rapor.md"))
    p.add_argument("--tablo", default=str(KOK / "kanit" / "olcumler.csv"))
    p.add_argument("--hepsi", action="store_true", help="tabloda bulunan sayıları da göster")
    a = p.parse_args()
    if hasattr(sys.stdout, "reconfigure"):
        sys.stdout.reconfigure(encoding="utf-8")      # Windows'ta dosyaya yönlendirirken de bozulmasın

    tablo = deger_oku(Path(a.tablo))
    satirlar = Path(a.rapor).read_text(encoding="utf-8").splitlines()
    bolum, kod_blogu, atla = "Kapak", False, False
    toplam = bulunan = 0
    cikti, kucukler, gecersizler = {}, {}, []
    for no, satir in enumerate(satirlar, 1):
        if satir.lstrip().startswith("```"):
            kod_blogu = not kod_blogu
            continue
        if kod_blogu:
            continue
        if satir.startswith("#"):
            bolum = satir.lstrip("#").strip()
            atla = any(bolum.startswith(b) for b in ATLANAN_BOLUMLER)
            continue
        if atla or satir.lstrip().startswith("![") or re.match(r"^\|[\s:|-]+\|$", satir):
            continue
        govde = re.sub(r"^\s*\d+\.\s", lambda m: " " * len(m[0]), satir)   # numaralı liste imi
        for ham, deger, hane, olcek, sutun, birim in sayilar(govde):
            toplam += 1
            if hane == 0 and olcek == 1 and deger < 100:
                kucukler.setdefault(bolum, {}).setdefault(no, []).append(f"{ham}{birim}")
                continue
            eslesen, k = esles(deger, hane, olcek, tablo)
            if eslesen:
                bulunan += 1
            if eslesen and eslesen.get("tur", "").strip() == "geçersiz":
                gecersizler.append(f"  {no:4d}  {ham:>12}   {eslesen['deney']} · {eslesen['olcut']} ({eslesen['kaynak']})")
            if eslesen and not a.hepsi:
                continue
            bas, son = max(0, sutun - 45), min(len(satir), sutun + len(ham) + 45)
            baglam = ("…" if bas else "") + satir[bas:son].strip() + ("…" if son < len(satir) else "")
            not_ = ""
            if eslesen:
                donusum = "" if k == 1 else f" (×{k:g})"
                not_ = f"   ✓ {eslesen['deney']} · {eslesen['olcut']} = {eslesen['deger']}{donusum}"
            cikti.setdefault(bolum, []).append(f"  {no:4d}  {ham:>12}   {baglam}{not_}")

    print(f"Rapor: {a.rapor} · ölçüm tablosu: {len(tablo)} sayısal satır")
    kucuk = sum(len(v) for b in kucukler.values() for v in b.values())
    print(f"Rapordaki sayı: {toplam} · tabloda bulunan: {bulunan} · bulunamayan: {toplam - bulunan - kucuk}"
          f" · gözle bakılacak küçük tam sayı: {kucuk}")
    kalan = [s for s in satirlar if "⟪" in s]
    if kalan:
        print(f"Not: raporda {len(kalan)} satırda doldurulmamış ⟪…⟫ alanı var; o alanlar sayılmadı.")
    print("\n# 1. Ölçüm tablosunda bulunamayan sayılar")
    for bolum, liste in cikti.items():
        print(f"\n## {bolum}")
        print("\n".join(liste))
    if gecersizler:
        print("\n# Geçersiz işaretli bir ölçümle eşleşenler: raporda geçersiz diye mi anılıyor?")
        print("\n".join(gecersizler))
    print("\n# 2. Küçük tam sayılar (çoğu yapılandırma; ölçüm olanların kaynağı tabloda mı?)")
    for bolum, satirlar_ in kucukler.items():
        print(f"\n## {bolum}")
        for no, liste in satirlar_.items():
            print(f"  {no:4d}  " + " · ".join(liste))


if __name__ == "__main__":
    main()
