"""Toplu hattın performans kararını büyük veride ölçer (Z5, H5 §5.2).

Karar: IP boyut tablosuyla birleştirmede broadcast (map tarafı) join. Karşılaştırılan koşullar:

* broadcast-8   — mevcut kod: `F.broadcast(ip_bilgisi)`, `spark.sql.shuffle.partitions=8`
* sortmerge-8   — broadcast kapalı: Spark büyük tarafı da shuffle eder (SortMergeJoin)
* broadcast-200 — Spark'ın varsayılan 200 shuffle bölümü (kit 8'e indirir)

Ham JSON bir kez temizlenip Parquet'e yazılır; her koşul aynı Parquet'i okur, IP tablosuyla birleştirir
ve kurum türü × rota başına istek ve 5xx sayar. Her koşul bir ısınma ve beş ölçülen turla, turlar
arasında sırası döndürülerek çalışır. Shuffle yazma baytı Spark UI REST API'sinden alınır.

    spark-submit is/toplu_karar_deneyi.py --ui-bekle 180
"""
import argparse
import json
import time
from statistics import mean, median
from urllib.request import urlopen

from pyspark.sql import SparkSession, functions as F

from toplu_log import HAM, IP_BILGISI, LOG_SEMASI

KOSULLAR = (
    ("broadcast-8", True, 8),
    ("sortmerge-8", False, 8),
    ("broadcast-200", True, 200),
)
TUR = 5


def temiz_hazirla(spark, ham_yolu, hedef):
    """toplu_log.py ile aynı tekilleştirme ve doğrulama."""
    ham = spark.read.schema(LOG_SEMASI).option("recursiveFileLookup", "true").json(ham_yolu)
    temiz = (
        ham.dropDuplicates()
        .withColumn("olay_zamani", F.try_to_timestamp("olay_zamani"))
        .withColumn("yol", F.trim("yol"))
        .dropna()
        .filter(
            (F.length(F.trim("ip")) > 0)
            & (F.length(F.trim("yontem")) > 0)
            & (F.length("yol") > 0)
            & (F.length(F.trim("ajan")) > 0)
            & F.col("durum").between(100, 599)
            & (F.col("bayt") >= 0)
            & F.col("sure_ms").between(0.0, 1.7976931348623157e308)
        )
    )
    temiz.write.mode("overwrite").parquet(hedef)


def ip_tablosu(spark, yol):
    return (
        spark.read.option("header", "true")
        .schema("ip STRING, ulke STRING, kurum_turu STRING")
        .csv(yol).dropna().dropDuplicates()
        .groupBy("ip")
        .agg(F.count("*").alias("eslesme"), F.min("kurum_turu").alias("kurum_turu"))
    )


def sorgu(spark, temiz_yolu, boyut, broadcast):
    sag = F.broadcast(boyut) if broadcast else boyut
    return (
        spark.read.parquet(temiz_yolu).join(sag, "ip", "left")
        .select(
            F.regexp_replace("yol", r"^(/urun|/api/stok)/[0-9]+$", "$1/{id}").alias("rota"),
            F.when(F.col("eslesme") == 1, F.col("kurum_turu")).otherwise("belirsiz").alias("kurum_turu"),
            "durum",
        )
        .groupBy("kurum_turu", "rota")
        .agg(
            F.count("*").alias("istek"),
            F.count(F.when(F.col("durum").between(500, 599), 1)).alias("hata_5xx"),
        )
    )


def ayarla(spark, broadcast, bolum):
    spark.conf.set("spark.sql.shuffle.partitions", str(bolum))
    esik = "10485760" if broadcast else "-1"
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", esik)
    spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", esik)


def strateji(df):
    plan = df._jdf.queryExecution().executedPlan().toString()
    for ad in ("BroadcastHashJoin", "SortMergeJoin", "ShuffledHashJoin"):
        if ad in plan:
            return ad
    return "bilinmiyor"


def sonuc_sozlugu(satirlar):
    return {(s.kurum_turu, s.rota): (s.istek, s.hata_5xx) for s in satirlar}


def ui_json(adres, yol):
    with urlopen(adres.rstrip("/") + "/api/v1" + yol, timeout=10) as yanit:
        return json.loads(yanit.read())


def shuffle_baytlari(spark):
    """Her iş grubunun (koşul-tur) aşamalarındaki toplam shuffle yazma baytı."""
    try:
        adres = spark.sparkContext.uiWebUrl
        uygulama = spark.sparkContext.applicationId
        isler = ui_json(adres, f"/applications/{uygulama}/jobs")
        asamalar = ui_json(adres, f"/applications/{uygulama}/stages")
    except Exception as hata:  # UI kapalıysa ölçüm yine de sürer
        print(f"Spark UI'dan shuffle baytı okunamadı: {hata}")
        return {}
    asama_bayt = {}
    for asama in asamalar:
        asama_bayt[asama["stageId"]] = asama_bayt.get(asama["stageId"], 0) + int(asama.get("shuffleWriteBytes", 0))
    grup_asamalari = {}  # AQE bir sorguyu birkaç işe böler; atlanan aşama iki kez sayılmasın
    for is_ in isler:
        grup = is_.get("jobGroup")
        if grup:
            grup_asamalari.setdefault(grup, set()).update(is_.get("stageIds", []))
    return {grup: sum(asama_bayt.get(a, 0) for a in kimlikler) for grup, kimlikler in grup_asamalari.items()}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--ham", default=HAM)
    p.add_argument("--ip-bilgisi", default=IP_BILGISI)
    p.add_argument("--temiz", default="s3a://islenmis/karar-deneyi/temiz")
    p.add_argument("--ui-bekle", type=int, default=0, help="sonunda Spark UI'ı kaç saniye açık tut")
    a = p.parse_args()

    spark = (
        SparkSession.builder.appName("BSM461-toplu-karar-deneyi")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    sc = spark.sparkContext
    try:
        sc.setJobGroup("hazirlik", "Ham JSON'u temizle ve Parquet'e yaz")
        temiz_hazirla(spark, a.ham, a.temiz)
        satir = spark.read.parquet(a.temiz).count()
        boyut = ip_tablosu(spark, a.ip_bilgisi)
        print(f"Karar deneyi: {satir} temiz satır · {TUR} tur · koşullar: "
              + ", ".join(ad for ad, _, _ in KOSULLAR), flush=True)

        kayit = {ad: {"broadcast": b, "shuffle_bolum": n, "sureler_ms": []} for ad, b, n in KOSULLAR}
        beklenen = None
        for ad, b, n in KOSULLAR:  # ısınma + plan
            ayarla(spark, b, n)
            df = sorgu(spark, a.temiz, boyut, b)
            kayit[ad]["strateji"] = strateji(df)
            print(f"\n=== PLAN · {ad} · {kayit[ad]['strateji']} ===", flush=True)
            df.explain(mode="formatted")
            sc.setJobGroup(f"{ad}-isinma", f"{ad} ısınma")
            sonuc = sonuc_sozlugu(df.collect())
            if beklenen is None:
                beklenen = sonuc
            elif sonuc != beklenen:
                raise RuntimeError(f"{ad} farklı sonuç verdi.")

        for tur in range(1, TUR + 1):
            kayma = (tur - 1) % len(KOSULLAR)
            for ad, b, n in KOSULLAR[kayma:] + KOSULLAR[:kayma]:
                ayarla(spark, b, n)
                df = sorgu(spark, a.temiz, boyut, b)
                sc.setJobGroup(f"{ad}-{tur}", f"{ad} tur {tur}")
                baslangic = time.perf_counter()
                sonuc = sonuc_sozlugu(df.collect())
                kayit[ad]["sureler_ms"].append(round((time.perf_counter() - baslangic) * 1000, 1))
                if sonuc != beklenen:
                    raise RuntimeError(f"{ad} tur {tur}: sonuç değişti.")

        baytlar = shuffle_baytlari(spark)
        print("\nkoşul | join | shuffle bölüm | süreler (ms) | ortalama | ortanca | shuffle yazma (bayt)")
        for ad, k in kayit.items():
            turlar = [baytlar.get(f"{ad}-{t}") for t in range(1, TUR + 1)]
            turlar = [t for t in turlar if t is not None]
            k["shuffle_yazma_bayt"] = int(median(turlar)) if turlar else None
            k["ortalama_ms"] = round(mean(k["sureler_ms"]), 1)
            k["ortanca_ms"] = round(median(k["sureler_ms"]), 1)
            print(f"{ad} | {k['strateji']} | {k['shuffle_bolum']} | "
                  f"{' / '.join(str(s) for s in k['sureler_ms'])} | {k['ortalama_ms']} | "
                  f"{k['ortanca_ms']} | {k['shuffle_yazma_bayt']}")
        print("SONUC_JSON " + json.dumps({"temiz_satir": satir, "tur": TUR, "kosullar": kayit},
                                         ensure_ascii=False), flush=True)

        if a.ui_bekle:
            print(f"\nSpark UI açık: http://localhost:4040 · {a.ui_bekle} saniye. "
                  "Stages sekmesinin ve en uzun aşamanın 'Summary Metrics' tablosunun "
                  "ekran görüntüsünü alın.", flush=True)
            time.sleep(a.ui_bekle)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
