"""Deney çıktılarını okur; özeti, ölçüm tablosu satırlarını ve rapordaki ⟪…⟫ alanlarının değerlerini üretir.

    python3 deneyler/ozet.py            # kanit/deney-ozeti.md, kanit/rapor-degerleri.json, olcumler.csv
    python3 deneyler/ozet.py --doldur   # ayrıca belgeler/rapor.md ve sunum.md'deki ⟪anahtar⟫ alanlarını doldurur

Yalnız Python standart kütüphanesi kullanır. Eksik deney varsa o deneyin alanları boş kalır ve listelenir.
"""
import argparse
import csv
import json
import math
import re
import sys
from pathlib import Path

KOK = Path(__file__).resolve().parents[1]
KANIT = KOK / "kanit"
TEPE_HIZI = 12000      # senaryo kartı: ortalama 1.500 × 8
PAY = 1.5              # bölüm hesabında %50 pay
KAYIP_SINIRI = 1.0     # senaryo kartı: geç kalıp atılan en fazla %1
ISARET = re.compile(r"⟪([^⟫]+)⟫")


# ── biçimlendirme (Türkçe: binlik nokta, ondalık virgül) ──────────────────────
def sayi(n):
    return f"{int(round(n)):,}".replace(",", ".")


def ondalik(x, basamak=1):
    if x == 0:
        return "0"
    metin = f"{x:,.{basamak}f}"
    return metin.replace(",", "§").replace(".", ",").replace("§", ".")


def yuzde(pay, payda, basamak=2):
    return ondalik(100 * pay / payda, basamak) if payda else "0"


def kat(a, b):
    return ondalik(a / b, 1) if b else "—"


def saat_araligi(saat):
    return f"{saat:02d}.00–{saat:02d}.59"


def tam(metin):
    return int(re.sub(r"[^0-9]", "", metin))


# ── okuma yardımcıları ──────────────────────────────────────────────────────
def csv_oku(yol):
    with yol.open(encoding="utf-8", newline="") as akis:
        return list(csv.DictReader(akis))


def json_oku(yol):
    return json.loads(yol.read_text(encoding="utf-8"))


def son_dosya(desen):
    adaylar = sorted(KANIT.glob(desen), key=lambda p: p.stat().st_mtime)
    return adaylar[-1] if adaylar else None


def satir_bul(yol, desen):
    for satir in yol.read_text(encoding="utf-8", errors="replace").splitlines():
        eslesme = re.search(desen, satir)
        if eslesme:
            return eslesme
    return None


class Toplayici:
    def __init__(self):
        self.d = {}          # rapor alanları (biçimlendirilmiş metin)
        self.ham = {}        # olcumler.csv için ham değerler: anahtar → (deney, ölçüt, değer, birim, kaynak, koşul)
        self.eksik = []      # bulunamayan deney çıktıları
        self.uyari = []      # tutarlılık uyarıları

    def ekle(self, anahtar, metin, deger=None, deney="", birim="", kaynak="", kosul=""):
        self.d[anahtar] = metin
        if deger is not None:
            self.ham[anahtar] = (deney, anahtar, deger, birim, kaynak, kosul)


# ── Z8 watermark ────────────────────────────────────────────────────────────
def watermark(t):
    yol = KANIT / "watermark-deneyi.csv"
    if not yol.exists():
        t.eksik.append("Watermark deneyi (deneyler/01_watermark.sh)")
        return
    satirlar = {r["kosu"]: r for r in csv_oku(yol)}  # aynı koşu tekrar edildiyse sonuncusu
    adlar = {"kart": "kart", "gec30": "gec30", "gec30-w1": "gec30w1"}
    olcum = {}
    for kosu, on in adlar.items():
        r = satirlar.get(kosu)
        sayim_yolu = KANIT / "watermark" / f"{r['deney']}-sayim.json" if r else None
        if not r or not sayim_yolu.exists():
            t.eksik.append(f"Watermark koşusu: {kosu}")
            continue
        s = json_oku(sayim_yolu)
        gonderilen = int(r["uretici_gonderilen"])
        gecerli = s["gecerli_tekil"]
        kayip = s["kaybolan"]
        olcum[on] = {"r": r, "s": s, "kayip_yuzde": 100 * kayip / gecerli if gecerli else 0.0}
        kaynak = f"kanit/watermark/{r['deney']}-sayim.json"
        kosul = f"gec_orani={r['gec_orani']}, watermark={r['watermark']}, {r['sure_s']} s × {r['hiz']} olay/s, 8 bölüm"
        deney = f"Z8 watermark {kosu}"
        for alan, deger, birim in (
            ("gonderilen", gonderilen, "olay"),
            ("kafka", s["kafka_mesaj"], "mesaj"),
            ("tekrar", s["kafka_birebir_tekrar"], "mesaj"),
            ("gecersiz", max(gonderilen - gecerli, 0), "olay"),
            ("gecerli", gecerli, "olay"),
            ("gec", s["gec_olay"], "olay"),
            ("temiz", s["temiz_tekil"], "olay"),
            ("kayip", kayip, "olay"),
            ("pencere", s["pencere_toplami"], "istek"),
        ):
            t.ekle(f"{on}_{alan}", sayi(deger), deger, deney, birim, kaynak, kosul)
        t.ekle(f"{on}_kayip_yuzde", ondalik(olcum[on]["kayip_yuzde"], 2), round(olcum[on]["kayip_yuzde"], 4),
               deney, "%", kaynak, kosul)
        t.ekle(f"{on}_temiz_tekrar", sayi(s["temiz_tekrar_eden"]), s["temiz_tekrar_eden"], deney, "olay", kaynak, kosul)
        if int(r["temiz_tekil_akis"]) != s["temiz_tekil"]:
            t.uyari.append(f"{kosu}: akışın raporladığı temiz ({r['temiz_tekil_akis']}) ile Delta sayımı "
                           f"({s['temiz_tekil']}) farklı.")
        if s["kafkada_olmayan_temiz"]:
            t.uyari.append(f"{kosu}: temiz tabloda Kafka'da olmayan {s['kafkada_olmayan_temiz']} olay var.")
        if s["kafka_mesaj"] != int(r["kafka_uc_ofset"]):
            t.uyari.append(f"{kosu}: Kafka uç ofset toplamı ({r['kafka_uc_ofset']}) ile okunan mesaj "
                           f"({s['kafka_mesaj']}) farklı.")

    if "kart" in olcum:
        t.ekle("wm_sure", sayi(int(olcum["kart"]["r"]["sure_s"])))
        t.ekle("wm_hiz", sayi(int(olcum["kart"]["r"]["hiz"])))
    if len(olcum) < 3:
        return

    def kayip_cumlesi(on, oncul):
        s, y = olcum[on]["s"], olcum[on]["kayip_yuzde"]
        if s["kaybolan"] == 0:
            return f"{oncul} watermark hiçbir olayı atmadı."
        return f"{oncul} watermark {sayi(s['kaybolan'])} olayı (%{ondalik(y, 2)}) attı."

    kart, g30, w1 = olcum["kart"], olcum["gec30"], olcum["gec30w1"]
    gec_ustu_60 = sum(w1["s"]["kaybolan_gecikme_dagilimi"][k] for k in ("gec_60_300s", "gec_300_600s", "gec_600s_ustu"))
    parcalar = [
        kayip_cumlesi("kart", "Kart oranında 10 dakikalık"),
        "Kayıp sınırı (%1) " + ("karşılandı." if kart["kayip_yuzde"] <= KAYIP_SINIRI else "aşıldı."),
        kayip_cumlesi("gec30", "%30 geç veride de 10 dakikalık"),
    ]
    if g30["s"]["kaybolan"] == 0:
        parcalar.append("Üreticinin geç olayları en fazla 10 dakika geç geldiği için hepsi watermark içinde kaldı.")
    parcalar.append(kayip_cumlesi("gec30w1", "Aynı %30 geç veride 1 dakikalık"))
    if w1["s"]["kaybolan"]:
        kimler = ("Kaybolanların hepsi" if gec_ustu_60 == w1["s"]["kaybolan"]
                  else f"Kaybolan {sayi(w1['s']['kaybolan'])} olaydan {sayi(gec_ustu_60)} tanesi")
        parcalar.append(f"{kimler} 60 saniyeden geç gelmişti; kısa watermark pencereyi yaklaşık 9 dakika erken kesinleştirir ama kayıp, "
                        f"kartın izin verdiği %1’in {kat(w1['kayip_yuzde'], KAYIP_SINIRI)} katıdır.")
    farklar = [(k, o["s"]["temiz_tekil"] - o["s"]["pencere_toplami"]) for k, o in olcum.items()]
    if all(f == 0 for _, f in farklar):
        parcalar.append("Üç koşuda da pencere toplamı temiz tabloya eşitti; pencere sorgusu ayrıca olay atmadı.")
    else:
        parcalar.append("Pencere toplamı ile temiz tablo arasındaki fark: "
                        + ", ".join(f"{k} {sayi(f)}" for k, f in farklar)
                        + "; fark, ikinci sorgunun watermark’ının da geç olay atmasından gelir.")
    t.ekle("wm_yorum", " ".join(parcalar))
    t.ekle("wm_odun_yorum",
           f"ölçümde kart oranında kayıp %{ondalik(kart['kayip_yuzde'], 2)}, %30 geç veride "
           f"%{ondalik(g30['kayip_yuzde'], 2)} oldu; 1 dakikalık watermark aynı veride "
           f"%{ondalik(w1['kayip_yuzde'], 2)} kaybettirdi.")


# ── Z8 yeniden başlatma ─────────────────────────────────────────────────────
def yeniden_baslatma(t):
    yol = KANIT / "yeniden-baslatma.csv"
    if not yol.exists():
        t.eksik.append("Yeniden başlatma deneyi (deneyler/02_yeniden_baslatma.sh)")
        return
    r = csv_oku(yol)[-1]
    sayim = KANIT / "yeniden-baslatma" / f"{r['deney']}-sayim.json"
    if not sayim.exists():
        t.eksik.append("Yeniden başlatma sayımı")
        return
    s = json_oku(sayim)
    kaynak, deney = f"kanit/yeniden-baslatma/{r['deney']}-sayim.json", "Z8 yeniden başlatma"
    kosul = f"SIGKILL {r['cokme_s']}. s, {r['sure_s']} s × {r['hiz']} olay/s, --cikti s3"
    t.ekle("yb_sure", sayi(int(r["sure_s"])))
    t.ekle("yb_cokme_s", sayi(int(r["cokme_s"])))
    for alan, deger, birim in (
        ("cokme_kafka", int(r["cokme_aninda_kafka"]), "mesaj"),
        ("gecerli", s["gecerli_tekil"], "olay"),
        ("temiz_tekil", s["temiz_tekil"], "olay"),
        ("kayip", s["kaybolan"], "olay"),
        ("tekrar", s["temiz_tekrar_eden"], "olay"),
        ("pencere", s["pencere_toplami"], "istek"),
    ):
        t.ekle(f"yb_{alan}", sayi(deger), deger, deney, birim, kaynak, kosul)
    kayip, tekrar = s["kaybolan"], s["temiz_tekrar_eden"]
    pencere_esit = s["pencere_toplami"] == s["temiz_tekil"]
    if kayip == 0 and tekrar == 0:
        uzun = ("Çökme hiçbir olayı kaybettirmedi, hiçbir olayı iki kez yazdırmadı. Spark yarıda kalan yığını "
                "checkpoint’ten yeniden yürüttü; Delta, `txnVersion` sayesinde daha önce yazılmış yığının ikinci commit’ini atladı.")
        kisa = "çökme ve yeniden başlatmada kaybolan da iki kez yazılan da olay olmadı."
    else:
        uzun = (f"Çökmeden sonra {sayi(kayip)} olay kayboldu ve {sayi(tekrar)} olay temiz tabloya iki kez yazıldı. "
                + ("Kaybolanların gecikme dağılımı: "
                   + ", ".join(f"{k} {v}" for k, v in s["kaybolan_gecikme_dagilimi"].items() if v) + "." if kayip else ""))
        kisa = (f"bu deneyde {sayi(kayip)} olay kayboldu ve {sayi(tekrar)} olay iki kez yazıldı; "
                "garanti bu yüzden ölçümde tam bir kez değil, "
                + ("en az bir kez" if tekrar else "en fazla bir kez") + " olarak kaldı.")
        t.uyari.append("Yeniden başlatmada kayıp/tekrar var: rapordaki 'tam bir kez' iddiasını gözden geçirin.")
    if not pencere_esit:
        uzun += (f" Pencere toplamı ({sayi(s['pencere_toplami'])}) temiz tablodan "
                 f"({sayi(s['temiz_tekil'])}) farklıdır.")
    t.ekle("yb_yorum", uzun)
    t.ekle("yb_yorum_kisa", kisa)


# ── Z8 bölüm kapasitesi, Z11 tepe yük ───────────────────────────────────────
def tam_yigin_hizi(h):
    """İlk (ısınma) ve kısmi son yığın hariç tam yığınlarda toplam olay ÷ toplam süre."""
    tam = [y for y in h["yiginlar"][1:] if y["satir"] >= 0.9 * h["batch_limit"]] or h["yiginlar"][1:] or h["yiginlar"]
    satir = sum(y["satir"] for y in tam)
    return satir / (sum(y["sure_ms"] for y in tam) / 1000), len(tam), satir


def kapasite(t):
    p1, p8 = son_dosya("bolum-kapasitesi/bk-p1-*-hiz.json"), son_dosya("bolum-kapasitesi/bk-p8-*-hiz.json")
    if not p1 or not p8:
        t.eksik.append("Bölüm kapasitesi (deneyler/03_bolum_kapasitesi.sh, bölüm A)")
    else:
        h1, h8 = json_oku(p1), json_oku(p8)
        hiz1, yigin1, satir1 = tam_yigin_hizi(h1)
        hiz8, yigin8, satir8 = tam_yigin_hizi(h8)
        kosul = (f"birikim eritme, maxOffsetsPerTrigger={h1['batch_limit']}; ilk (ısınma) ve kısmi son yığın hariç "
                 "tam yığınlarda toplam olay ÷ toplam süre")
        t.ekle("bk1_hiz", sayi(hiz1), round(hiz1, 1), "Z8 bölüm kapasitesi 1 bölüm", "olay/s",
               f"kanit/bolum-kapasitesi/{p1.name}", f"{yigin1} tam yığın, {satir1} olay; {kosul}")
        t.ekle("bk8_hiz", sayi(hiz8), round(hiz8, 1), "Z8 bölüm kapasitesi 8 bölüm", "olay/s",
               f"kanit/bolum-kapasitesi/{p8.name}", f"{yigin8} tam yığın, {satir8} olay; {kosul}")
        t.ekle("bk1_olay", sayi(sum(y["satir"] for y in h1["yiginlar"])))
        t.ekle("bk_paralellik", sayi(h1["spark_paralellik"]))
        t.ekle("bk_olcek_kat", kat(hiz8, hiz1), round(hiz8 / hiz1, 3), "Z8 bölüm kapasitesi ölçeklenme", "kat",
               f"kanit/bolum-kapasitesi/{p8.name}", "8 bölüm hızı ÷ 1 bölüm hızı, aynı bilgisayar")
        en_az = math.ceil(TEPE_HIZI / hiz1)
        oneri = math.ceil(PAY * TEPE_HIZI / hiz1)
        t.ekle("bk_min_bolum", sayi(en_az), en_az, "Z8 bölüm hesabı", "bölüm",
               f"kanit/bolum-kapasitesi/{p1.name}", f"⌈{TEPE_HIZI} ÷ {round(hiz1, 1)}⌉")
        t.ekle("bk_onerilen_bolum", sayi(oneri), oneri, "Z8 bölüm hesabı", "bölüm",
               f"kanit/bolum-kapasitesi/{p1.name}", f"⌈{PAY} × {TEPE_HIZI} ÷ {round(hiz1, 1)}⌉")
        paralel = h1["spark_paralellik"]
        if oneri <= 8:
            karar = "Seçtiğimiz 8 bölüm bu hesabı payıyla karşılıyor."
        elif en_az <= 8:
            karar = (f"Her bölüm ayrı bir yürütücüde bu hızla işlenirse 8 bölüm tepe hızını karşılar ama %50 payı "
                     f"bırakmaz; üretimde konuyu {sayi(oneri)} bölümle açarız.")
        else:
            karar = f"8 bölüm tepe hızına yetmez; üretimde konuyu {sayi(oneri)} bölümle açarız."
        if hiz8 / hiz1 < 0.75 * 8:
            karar += (f" Bu hesap bölümlerin ayrı makinelerde işlendiğini varsayar. Aynı bilgisayarda 8 bölüm, tek "
                      f"bölümün {kat(hiz8, hiz1)} katı hız verdi, 8 katı değil: görevler aynı {sayi(paralel)} çekirdeği "
                      "ve yaklaşık 1 GB’lık Spark belleğini paylaşıyor (günlüklerde bellek uyarıları var).")
        t.ekle("bk_karar", karar)
        if hiz8 < TEPE_HIZI:
            z1 = (f"ama tek bilgisayarda 8 bölüm bile yalnız {sayi(hiz8)} olay/s işledi, tepe hızının "
                  f"%{ondalik(100 * hiz8 / TEPE_HIZI, 0)} kadarı. Tepe yükü tek makinenin işleme gücünü aşar; akış "
                  "katmanı 1×’te de dağıtık olmalıdır.")
        else:
            z1 = (f"tek bilgisayarda 8 bölüm {sayi(hiz8)} olay/s işledi ve tepe hızına yetti. Yani 1×’te dağıtık "
                  "kurulumu hız değil, (2) ve (3)’teki çökme sonrası birikimi eritme payı ve hata toleransı ile 10× "
                  "büyüme gerektirir.")
        t.ekle("bk_z1_yorum", z1)

    ozet = son_dosya("bolum-kapasitesi/tepe-*-ozet.csv")
    if not ozet:
        t.eksik.append("Tepe yük deneyi (deneyler/03_bolum_kapasitesi.sh, bölüm B)")
        return
    r = csv_oku(ozet)[-1]
    kaynak, deney = f"kanit/bolum-kapasitesi/{ozet.name}", "Z11 tepe yük"
    kosul = f"{r['hiz']} olay/s × {r['sure_s']} s, 8 bölüm, tetik 5 s"
    en_uzun_ms = int(r["en_uzun_yigin_ms"] or 0)
    geride = int(r["geride_kalan_yigin"] or 0)
    t.ekle("tepe_hiz", sayi(int(r["hiz"])))
    t.ekle("tepe_sure", sayi(int(r["sure_s"])))
    t.ekle("tepe_gonderilen", sayi(int(r["uretici_gonderilen"])), int(r["uretici_gonderilen"]), deney, "olay", kaynak, kosul)
    t.ekle("tepe_geride", sayi(geride), geride, deney, "yığın", kaynak, kosul)
    t.ekle("tepe_en_uzun_s", ondalik(en_uzun_ms / 1000, 1), en_uzun_ms, deney, "ms", kaynak, kosul)
    if geride == 0:
        yorum = f"Saniyede {sayi(int(r['hiz']))} olayda hiçbir mikro-yığın 5 saniyelik tetiği aşmadı; akış yükü kaldırdı."
    else:
        yorum = (f"Saniyede {sayi(int(r['hiz']))} olayda {sayi(geride)} mikro-yığın 5 saniyelik tetiği aştı, "
                 f"en uzunu {ondalik(en_uzun_ms / 1000, 1)} saniye sürdü; "
                 + ("bu tek başına 30 saniyelik uyarı hedefini aşar." if en_uzun_ms > 30000
                    else "30 saniyelik hedefin altında kaldı ama birikim sürerse uyarı gecikir."))
    yorum += f" Üretici bitince bekleyen veri işlendi ve temiz tabloya {sayi(int(r['temiz_tekil_akis']))} olay girdi."
    t.ekle("tepe_yorum", yorum)


# ── toplu hat (Z2, Z4, Z5, Z10) ─────────────────────────────────────────────
def toplu(t):
    dizin = KANIT / "toplu-3m"
    explain = KANIT / "explain-toplu-3m.txt"
    if not explain.exists():
        t.eksik.append("Toplu hat (deneyler/04_toplu_3m.sh)")
        return
    m = satir_bul(explain, r"Ham satır: (\d+) \| tekrar: (\d+) \| geçersiz tekil: (\d+) \| temiz: (\d+)")
    if not m:
        t.eksik.append("Toplu iş çıktısında 'Ham satır' satırı")
        return
    ham, tekrar, gecersiz, temiz = map(int, m.groups())
    kaynak, deney, kosul = "kanit/explain-toplu-3m.txt", "Z10 toplu 3M kalite", "--toplu 3000000 --gun 14"
    for alan, deger in (("ham", ham), ("tekrar", tekrar), ("gecersiz", gecersiz), ("temiz", temiz)):
        t.ekle(f"t_{alan}", sayi(deger), deger, deney, "satır", kaynak, kosul)

    uretici = dizin / "uretici.log"
    m = satir_bul(uretici, r"✓ toplam ([0-9.]+) satır S3'e yazıldı \(içinde ([0-9.]+) tekrar\)") if uretici.exists() else None
    if m:
        t.ekle("uretici_tekrar", sayi(tam(m[2])), tam(m[2]), "Z3 bilerek tekrar (toplu)", "satır",
               "kanit/toplu-3m/uretici.log", kosul)
    else:
        t.eksik.append("Toplu üretici günlüğü")

    sureler = dizin / "sureler.csv"
    if sureler.exists():
        for r in csv_oku(sureler):
            if r["adim"] == "toplu_log":
                t.ekle("t_sure_dk", ondalik(int(r["saniye"]) / 60, 1), int(r["saniye"]), "Z5 toplu iş süresi",
                       "s", "kanit/toplu-3m/sureler.csv", "spark-submit dahil, uçtan uca")

    kalite = dizin / "kalite.json"
    if kalite.exists():
        k = json_oku(kalite)
        kaynak_k = "kanit/toplu-3m/veri-kalitesi.csv"
        for alan, anahtar in (("eksik", "eksik_alan"), ("null", "null_deger"), ("bos", "bos_metin"),
                              ("kusurlu", "eksik_null_veya_bos"), ("dosya", "ham_dosya")):
            t.ekle(f"k_{alan}", sayi(k[anahtar]), k[anahtar], "Z10 toplu 3M kalite", "satır" if alan != "dosya" else "dosya",
                   kaynak_k, kosul)
        t.ekle("k_kusur_yuzde", yuzde(k["eksik_null_veya_bos"], k["ham_satir"], 2),
               round(100 * k["eksik_null_veya_bos"] / k["ham_satir"], 4), "Z10 toplu 3M kalite", "%", kaynak_k, kosul)
        t.ekle("k_ort_dosya_mb", ondalik(k["ortalama_dosya_bayt"] / 1e6, 1), k["ortalama_dosya_bayt"],
               "Z4 ham dosya", "bayt", kaynak_k, "gün başına bir JSONL")
    else:
        t.eksik.append("Kirli veri sayımı (kalite.json)")

    trafik = dizin / "saatlik-trafik.csv"
    if trafik.exists():
        saatler = {int(r["saat_tr"]): int(r["istek"]) for r in csv_oku(trafik)}
        zirve = max(saatler, key=saatler.get)
        dip = min(saatler, key=saatler.get)
        t.ekle("zirve_saat_araligi", saat_araligi(zirve))
        t.ekle("zirve_istek", sayi(saatler[zirve]), saatler[zirve], "Z10 saatlik trafik", "istek",
               "kanit/toplu-3m/saatlik-trafik.csv", f"Türkiye saati {zirve}")
        t.ekle("dip_saat_araligi", saat_araligi(dip))
        t.ekle("dip_istek", sayi(saatler[dip]), saatler[dip], "Z10 saatlik trafik", "istek",
               "kanit/toplu-3m/saatlik-trafik.csv", f"Türkiye saati {dip}")
        t.ekle("zirve_dip_kat", kat(saatler[zirve], saatler[dip]))
    else:
        t.eksik.append("Saatlik trafik sonucu")

    rota = dizin / "rota-5xx.csv"
    if rota.exists():
        rotalar = [{"rota": r["rota"], "istek": int(r["istek"]), "hata": int(r["hata_5xx"]),
                    "oran": float(r["hata_yuzde"])} for r in csv_oku(rota)]
        adet, oran = rotalar[0], max(rotalar, key=lambda r: r["oran"])
        en_dusuk = min(r["oran"] for r in rotalar)
        for anahtar, r in (("adet_ilk", adet), ("oran_ilk", oran)):
            t.ekle(f"{anahtar}_rota", f"`{r['rota']}`")
        t.ekle("oran_ilk_oran", ondalik(oran["oran"], 2), oran["oran"], "Z10 rota 5xx", "%",
               "kanit/toplu-3m/rota-5xx.csv", oran["rota"])
        t.ekle("oran_min", ondalik(en_dusuk, 2), en_dusuk, "Z10 rota 5xx", "%", "kanit/toplu-3m/rota-5xx.csv", "ilk 10 rota")
        t.ekle("oran_max", ondalik(oran["oran"], 2))
        pay = 100 * adet["istek"] / temiz
        genel = 100 * sum(r["hata"] for r in rotalar) / sum(r["istek"] for r in rotalar)
        aralik = f"%{ondalik(en_dusuk, 2)}–%{ondalik(oran['oran'], 2)}"
        cumle = (f"`{adet['rota']}` {sayi(adet['istek'])} istekte {sayi(adet['hata'])} hatayla adette ilk sıradadır; "
                 f"rotanın temiz trafikteki payı %{ondalik(pay, 1)}, hata oranı %{ondalik(adet['oran'], 2)}.")
        if oran["oran"] - en_dusuk < 0.5:   # yüzde puan: oranlar neredeyse aynı
            cumle += (f" Hata oranı ise ilk 10 rotada {aralik} ile neredeyse aynıdır (fark "
                      f"{ondalik(oran['oran'] - en_dusuk, 2)} puan): hata adedini rotanın kendisi değil aldığı trafik "
                      "belirliyor, belirli bir rota arızalı görünmüyor.")
            kisa = (f"5xx oranı her rotada yaklaşık %{ondalik(genel, 1)}; en çok hatayı en çok trafik alan "
                    f"`{adet['rota']}` üretiyor ({sayi(adet['hata'])} / {sayi(adet['istek'])}).")
            ozet3 = (f"5xx oranı ilk 10 rotada {aralik} ile neredeyse aynı; hata adedini trafik belirliyor ve en çok "
                     f"hatayı trafiğin %{ondalik(pay, 1)} payını alan `{adet['rota']}` üretiyor.")
        else:
            cumle += (f" Hata oranında en sorunlu rota: `{oran['rota']}` ({sayi(oran['istek'])} istekte "
                      f"{sayi(oran['hata'])} hata, %{ondalik(oran['oran'], 2)}). İlk 10 rotanın hata oranları {aralik}.")
            kisa = (f"5xx adedinde ilk: `{adet['rota']}` ({sayi(adet['hata'])} / {sayi(adet['istek'])}); "
                    f"oranda ilk: `{oran['rota']}` (%{ondalik(oran['oran'], 2)}).")
            ozet3 = (f"5xx adedinde ilk rota `{adet['rota']}`, hata oranında ilk rota `{oran['rota']}` "
                     f"(%{ondalik(oran['oran'], 2)}).")
        t.ekle("rota_yorum", cumle)
        t.ekle("rota_kisa", kisa)
        t.ekle("rota_ozet", ozet3)
    else:
        t.eksik.append("Rota 5xx sonucu")

    bicim = dizin / "bicim-olcumu.txt"
    if bicim.exists():
        metin = bicim.read_text(encoding="utf-8", errors="replace")
        m = re.search(r"Biçim deneyi: (\d+) temiz satır", metin)
        if m:
            t.ekle("bicim_satir", sayi(int(m[1])))
        sonuc, aralik = {}, {}
        for ad, anahtar in (("JSON", "json"), ("Parquet/Snappy", "snappy"), ("Parquet/Zstandard", "zstd"),
                            ("Parquet/Gzip", "gzip")):
            m = re.search(rf"^{re.escape(ad)} \| (\d+) \| (\d+) \| ([^|]+)\| ([0-9.]+)\s*$", metin, re.M)
            if m:
                sonuc[anahtar] = (int(m[2]), float(m[4]))
                aralik[anahtar] = [float(x) for x in m[3].split("/")]
        if len(sonuc) == 4:
            json_bayt = sonuc["json"][0]
            for anahtar, (bayt, ms) in sonuc.items():
                t.ekle(f"{anahtar}_mb", ondalik(bayt / 1e6, 1), bayt, f"Z2 biçim {anahtar}", "bayt",
                       "kanit/toplu-3m/bicim-olcumu.txt", "tek dosya, 3M satırdan temiz veri")
                t.ekle(f"{anahtar}_ms", ondalik(ms, 1), ms, f"Z2 biçim {anahtar}", "ms (ortanca, 3 tur)",
                       "kanit/toplu-3m/bicim-olcumu.txt", "rota başına 5xx sorgusu")
                if anahtar != "json":
                    alan = "zstd_json_oran" if anahtar == "zstd" else f"{anahtar}_oran"
                    t.ekle(alan, ondalik(100 * bayt / json_bayt, 1), round(100 * bayt / json_bayt, 3),
                           f"Z2 biçim {anahtar}", "% (JSON’a göre)", "kanit/toplu-3m/bicim-olcumu.txt", "")
            adlar = {"json": "JSON", "snappy": "Parquet Snappy", "zstd": "Parquet Zstandard", "gzip": "Parquet Gzip"}
            ad0 = {"snappy": "Snappy", "zstd": "Zstandard", "gzip": "Gzip"}
            belirtme = {"snappy": "Snappy’yi", "zstd": "Zstandard’ı", "gzip": "Gzip’i"}
            parquet = {k: v for k, v in sonuc.items() if k != "json"}
            kucuk = min(sonuc, key=lambda k: sonuc[k][0])
            hizli = min(parquet, key=lambda k: parquet[k][1])
            yavas = max(parquet, key=lambda k: parquet[k][1])
            # En hızlı kodeğin en yavaş koşusu, ötekilerin en hızlı koşusundan uzunsa aralıklar örtüşür:
            # bu tekrar sayısıyla kodekler arasında hız farkı söylenemez.
            ayrik = all(max(aralik[hizli]) < min(aralik[k]) for k in parquet if k != hizli)
            pq_min = min(min(aralik[k]) for k in parquet)
            pq_max = max(max(aralik[k]) for k in parquet)
            js = aralik["json"]
            yorum = (f"En küçük dosya: {adlar[kucuk]} (JSON boyutunun %{ondalik(100 * sonuc[kucuk][0] / json_bayt, 1)} kadarı). "
                     f"Sorgu JSON’da {ondalik(min(js) / 1000, 1)}–{ondalik(max(js) / 1000, 1)} s, Parquet kodeklerinde "
                     f"{ondalik(pq_min / 1000, 1)}–{ondalik(pq_max / 1000, 1)} s sürdü; JSON’un ortanca süresi "
                     f"({ondalik(sonuc['json'][1], 1)} ms) Parquet ortancalarının {kat(sonuc['json'][1], parquet[yavas][1])}–"
                     f"{kat(sonuc['json'][1], parquet[hizli][1])} katı.")
            if ayrik:
                yorum += f" Parquet kodekleri içinde en hızlı okunan {ad0[hizli]} oldu ({ondalik(parquet[hizli][1], 1)} ms)."
            else:
                liste = ", ".join(f"{ad0[k]} {sayi(round(min(aralik[k])))}–{sayi(round(max(aralik[k])))} ms" for k in parquet)
                yorum += (f" Kodekler arasındaki fark ise koşudan koşuya oynamanın içinde kaldı ({liste}); üç tekrarla "
                          "kodeklerin okuma hızını ayırt edemiyoruz.")
            en_kucuk_pq = min(parquet, key=lambda k: parquet[k][0])
            ikinci = sorted(parquet, key=lambda k: parquet[k][0])[1]
            fark = 100 * (parquet[ikinci][0] / parquet[en_kucuk_pq][0] - 1)
            if ayrik and hizli != en_kucuk_pq and fark < 2:
                karar = (f"Arşiv için {belirtme[hizli]} seçiyoruz: boyutu en küçük dosyadan yalnız %{ondalik(fark, 1)} "
                         "büyük ve okuma süresi bütün koşularda ötekilerden kısaydı.")
            else:
                karar = (f"Arşiv için {belirtme[en_kucuk_pq]} seçiyoruz: üç kodek içinde en küçük dosyayı o verdi "
                         f"(sonraki {ad0[ikinci]}, %{ondalik(fark, 1)} büyük)"
                         + ("." if ayrik else "; okuma süreleri bu ölçümde ayırt edilemediği için karar boyuta dayanıyor."))
            t.ekle("bicim_karar", karar)
            t.ekle("bicim_yorum", yorum)
        else:
            t.eksik.append("Biçim ölçümü satırları")
        m = re.search(r"Tarihe bölünmüş Parquet: (\d+) dosya \| (\d+) bayt", metin)
        if m:
            t.ekle("pq_dosya", sayi(int(m[1])), int(m[1]), "Z4 tarihe bölünmüş Parquet", "dosya",
                   "kanit/toplu-3m/bicim-olcumu.txt", "")
            t.ekle("pq_ort_kb", ondalik(int(m[2]) / int(m[1]) / 1024, 1))
    else:
        t.eksik.append("Biçim ölçümü (bicim-olcumu.txt)")

    birlestirme = dizin / "dosya-birlestirme.txt"
    if birlestirme.exists():
        metin = birlestirme.read_text(encoding="utf-8", errors="replace")
        satirlar = {}
        for ad in ("önce", "sonra"):
            m = re.search(rf"^{ad} \| (\d+) dosya \| (\d+) bayt \| ([0-9.]+) bayt/dosya \| süreler: ([^|]+) ms \| ortanca: ([0-9.]+) ms", metin, re.M)
            if m:
                satirlar[ad] = (int(m[1]), int(m[2]), float(m[3]), float(m[5]), [float(x) for x in m[4].split("/")])
        if len(satirlar) == 2:
            once, sonra = satirlar["önce"], satirlar["sonra"]
            t.ekle("birlesik_dosya", sayi(sonra[0]), sonra[0], "Z4 dosya birleştirme sonra", "dosya",
                   "kanit/toplu-3m/dosya-birlestirme.txt", "")
            t.ekle("birlesik_ort_kb", ondalik(sonra[2] / 1024, 1))
            t.ekle("birlesik_once_ms", ondalik(once[3], 1), once[3], "Z4 dosya birleştirme önce", "ms (ortanca, 5 tur)",
                   "kanit/toplu-3m/dosya-birlestirme.txt", "")
            t.ekle("birlesik_sonra_ms", ondalik(sonra[3], 1), sonra[3], "Z4 dosya birleştirme sonra",
                   "ms (ortanca, 5 tur)", "kanit/toplu-3m/dosya-birlestirme.txt", "")
            fark = (sonra[3] - once[3]) / once[3] if once[3] else 0
            t.ekle("birlesik_yon", "indi" if fark < -0.05 else "çıktı" if fark > 0.05 else "çıktı; fark %5’in altında kaldı")
            ayri = max(sonra[4]) < min(once[4]) or max(once[4]) < min(sonra[4])
            t.ekle("birlesik_aralik", f"koşular önce {ondalik(min(once[4]) / 1000, 1)}–{ondalik(max(once[4]) / 1000, 1)} s, "
                   f"sonra {ondalik(min(sonra[4]) / 1000, 1)}–{ondalik(max(sonra[4]) / 1000, 1)} s; "
                   + ("iki düzenin aralıkları örtüşmedi" if ayri else "aralıklar örtüştü, fark gürültünün içinde"))
            kat_dosya = kat(once[0], sonra[0])
            if fark < -0.05:
                bk = ("Birleştirme hem nesne sayısını hem sorgu süresini azalttı; üretimde gün kapanınca o günün "
                      "dosyalarını birleştiren bir adım (Delta’da `OPTIMIZE`) çalıştırırız. Kitteki toplu iş bu adımı içermez.")
            elif fark <= 0.05:
                bk = (f"Birleştirme sorgu süresini değiştirmedi ama nesne sayısını {kat_dosya} kat azalttı; 30 günlük "
                      "saklamada listeleme maliyeti büyüyeceği için üretimde gün kapanınca birleştirme (Delta’da "
                      "`OPTIMIZE`) çalıştırırız. Kitteki toplu iş bu adımı içermez.")
            else:
                bk = (f"Birleştirme nesne sayısını {kat_dosya} kat azalttı ama sorguyu yavaşlattı: gün başına tek "
                      "dosya, o günün okumasını tek göreve indiriyor. Bu boyutta birleştirme yapmıyoruz; dosya sayısı "
                      "binlere çıkarsa yeniden ölçeriz.")
            t.ekle("birlesik_karar", bk)
            t.ekle("dosya_kat", kat(once[0], sonra[0]))
            if "pq_dosya" not in t.d:
                t.ekle("pq_dosya", sayi(once[0]))
                t.ekle("pq_ort_kb", ondalik(once[2] / 1024, 1))
        else:
            t.eksik.append("Dosya birleştirme satırları")
    else:
        t.eksik.append("Dosya birleştirme (dosya-birlestirme.txt)")

    karar = dizin / "karar-deneyi.json"
    if not karar.exists():
        t.eksik.append("Performans kararı (karar-deneyi.json)")
        return
    k = json_oku(karar)
    t.ekle("karar_satir", sayi(k["temiz_satir"]))
    kisa = {"broadcast-8": "b8", "sortmerge-8": "s8", "broadcast-200": "b200"}
    kos = k["kosullar"]
    for ad, on in kisa.items():
        c = kos[ad]
        kaynak = "kanit/toplu-3m/karar-deneyi.json"
        kosul = f"1 ısınma + {k['tur']} tur, shuffle.partitions={c['shuffle_bolum']}"
        t.ekle(f"{on}_strateji", f"`{c['strateji']}`")
        t.ekle(f"{on}_ort", ondalik(c["ortalama_ms"], 1), c["ortalama_ms"], f"Z5 karar {ad}", "ms (ortalama)", kaynak, kosul)
        t.ekle(f"{on}_med", ondalik(c["ortanca_ms"], 1), c["ortanca_ms"], f"Z5 karar {ad}", "ms (ortanca)", kaynak, kosul)
        bayt = c.get("shuffle_yazma_bayt")
        t.ekle(f"{on}_shuffle_mb", ondalik(bayt / 1e6, 2) if bayt is not None else "ölçülemedi",
               bayt, f"Z5 karar {ad}", "bayt (shuffle yazma)", kaynak, kosul)
    b8, s8, b200 = kos["broadcast-8"], kos["sortmerge-8"], kos["broadcast-200"]
    oran = s8["ortalama_ms"] / b8["ortalama_ms"]
    mb = lambda c: (ondalik(c["shuffle_yazma_bayt"] / 1e6, 2) + " MB") if c.get("shuffle_yazma_bayt") is not None else "ölçülemedi"
    if oran > 1.05:
        yorum = (f"Broadcast, sort-merge’e göre ortalama süreyi {ondalik(oran, 1)} kat kısalttı "
                 f"({ondalik(s8['ortalama_ms'], 1)} ms → {ondalik(b8['ortalama_ms'], 1)} ms); shuffle yazması "
                 f"{mb(s8)} → {mb(b8)}. Büyük taraf ağda taşınmadı, H5’teki gibi yalnız küçük tablo kopyalandı.")
    else:
        yorum = (f"Bu veri boyutunda broadcast sort-merge’den belirgin hızlı çıkmadı (ortalama "
                 f"{ondalik(b8['ortalama_ms'], 1)} ms ve {ondalik(s8['ortalama_ms'], 1)} ms); shuffle yazması yine de "
                 f"{mb(s8)} → {mb(b8)}. Tek bilgisayarda shuffle ağdan geçmediği için fark küçük kalır; gerçek "
                 "kümede taşınmayan her bayt ağ trafiğidir.")
    oran200 = b200["ortalama_ms"] / b8["ortalama_ms"]
    if oran200 > 1.05:
        yorum += (f" 200 shuffle bölümü 8’e göre {ondalik(oran200, 1)} kat yavaştı: her bölüm ayrı bir görev açar ve "
                  "bu veri boyutunda görev başlatma maliyeti işin kendisini aşar (kitin 8’e indirme gerekçesi).")
    elif oran200 < 0.95:
        yorum += (f" 200 bölüm 8’den hızlı çıktı ({ondalik(b200['ortalama_ms'], 1)} ms ve "
                  f"{ondalik(b8['ortalama_ms'], 1)} ms); toplu iş için bölüm sayısını artırmak bir sonraki adımdır.")
    else:
        yorum += (" 200 ile 8 bölüm arasında anlamlı fark çıkmadı; uyarlamalı yürütme (AQE) küçük bölümleri "
                  "birleştirdiği için fark kapanıyor.")
    yorum += " Kodda broadcast join " + ("ve 8 shuffle bölümü kalıyor." if oran200 >= 0.95 else "kalıyor.")
    t.ekle("karar_yorum", yorum)


def ortam(t):
    yol = KANIT / "ortam.txt"
    m = satir_bul(yol, r"dogrula\.sh --tam · (\d{4}-\d{2}-\d{2})") if yol.exists() else None
    if m:
        y, a, g = m[1].split("-")
        t.ekle("ortam_tarih", f"{int(g)}.{int(a)}.{y}")
    else:
        t.eksik.append("Ortam kanıtı (deneyler/00_ortam.sh)")


# ── çıktılar ────────────────────────────────────────────────────────────────
def olcumler_yaz(t):
    yol = KANIT / "olcumler.csv"
    satirlar = csv_oku(yol)
    alanlar = list(satirlar[0].keys())
    satirlar = [r for r in satirlar if r["tur"] != "ölçüm (deneyler)"]
    for deney, olcut, deger, birim, kaynak, kosul in t.ham.values():
        satirlar.append({"deney": deney, "olcut": olcut, "deger": deger, "birim": birim, "tekrar": 1,
                         "orneklem": "", "tur": "ölçüm (deneyler)", "sorumlu": "Ali / deneyler betikleri",
                         "kaynak": kaynak, "kosul": kosul})
    with yol.open("w", encoding="utf-8", newline="") as akis:
        yazici = csv.DictWriter(akis, fieldnames=alanlar, lineterminator="\n")
        yazici.writeheader()
        yazici.writerows(satirlar)
    return len(t.ham)


def doldur(t, dosya):
    metin = dosya.read_text(encoding="utf-8")
    yeni = ISARET.sub(lambda m: t.d.get(m[1], m[0]), metin)
    dosya.write_text(yeni, encoding="utf-8")
    return sorted(set(ISARET.findall(yeni)))


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--doldur", action="store_true", help="rapor.md ve sunum.md'deki ⟪anahtar⟫ alanlarını doldur")
    a = p.parse_args()

    t = Toplayici()
    for adim in (ortam, watermark, yeniden_baslatma, kapasite, toplu):
        try:
            adim(t)
        except (KeyError, ValueError, IndexError, json.JSONDecodeError) as hata:
            t.eksik.append(f"{adim.__name__}: okunamadı ({hata!r})")

    (KANIT / "rapor-degerleri.json").write_text(json.dumps(t.d, ensure_ascii=False, indent=2), encoding="utf-8")
    eklenen = olcumler_yaz(t) if t.ham else 0

    gereken = set()
    for dosya in (KOK / "belgeler/rapor.md", KOK / "belgeler/sunum.md"):
        gereken |= set(ISARET.findall(dosya.read_text(encoding="utf-8")))
    otomatik = {g for g in gereken if re.fullmatch(r"[a-z0-9_]+", g)}
    elle = sorted(gereken - otomatik)
    bos = sorted(g for g in otomatik if g not in t.d)

    ekran = [f for f in ("ortam.png", "spark-ui-asamalar.png", "spark-ui-gorev-dagilimi.png") if not (KANIT / f).exists()]
    satirlar = ["# Deney özeti", "", "`python3 deneyler/ozet.py` ile üretildi. Değerler `kanit/rapor-degerleri.json` içinde.", ""]
    satirlar += ["## Rapor alanları", "", "| Alan | Değer |", "|---|---|"]
    satirlar += [f"| `{k}` | {v} |" for k, v in sorted(t.d.items())]
    satirlar += ["", "## Eksik deney çıktıları", ""] + ([f"- {e}" for e in t.eksik] or ["- yok"])
    satirlar += ["", "## Tutarlılık uyarıları", ""] + ([f"- {u}" for u in t.uyari] or ["- yok"])
    satirlar += ["", "## Eksik ekran görüntüleri", ""] + ([f"- kanit/{e}" for e in ekran] or ["- yok"])
    satirlar += ["", "## Elle doldurulacak alanlar", ""] + ([f"- ⟪{e}⟫" for e in elle] or ["- yok"])
    satirlar += ["", "## Değeri hesaplanamayan alanlar", ""] + ([f"- ⟪{b}⟫" for b in bos] or ["- yok"])
    (KANIT / "deney-ozeti.md").write_text("\n".join(satirlar) + "\n", encoding="utf-8")

    print(f"Rapor alanı: {len(t.d)} / {len(otomatik)} · olcumler.csv’ye {eklenen} satır · kanit/deney-ozeti.md")
    for e in t.eksik:
        print(f"  eksik: {e}")
    for u in t.uyari:
        print(f"  ⚠️  {u}")
    if a.doldur:
        kalan = set()
        for dosya in (KOK / "belgeler/rapor.md", KOK / "belgeler/sunum.md"):
            kalan |= set(doldur(t, dosya))
        print(f"Dolduruldu. Kalan ⟪…⟫ alanı: {len(kalan)}")
        for k in sorted(kalan):
            print(f"  ⟪{k}⟫")
    return 0


if __name__ == "__main__":
    sys.exit(main())
