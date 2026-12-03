"""Bir akış deneyinin Kafka girdisini toplu okuyup akış çıktısıyla karşılaştırır (Z8, Z11).

Kafka konusundaki bütün mesajları baştan sona okur, akışla aynı doğrulamadan
(`akis_iskelet.temizle`) geçirir ve şunları sayar:

* Kafka mesajı, birebir tekrar ve geçersiz kayıt
* doğrulamadan geçen tekil olay (akışın sayması gereken olay)
* geç olaylar ve gecikme dağılımı (Kafka zamanı − olay zamanı)
* akışın temiz Delta tablosundaki olay, tekrar eden `olay_id` ve kaybolan olay
* pencere tablosundaki son sürümlerin toplam istek sayısı

Sonuç tek bir `SONUC_JSON {...}` satırı olarak yazılır; deney betikleri bu satırı kanit/ altına kaydeder.

    spark-submit is/deney_kafka_sayim.py --deney wm-kart-1203 --konu web-loglari-wm-kart-1203
"""
import argparse
import json

from pyspark.sql import SparkSession, Window, functions as F

from akis_iskelet import temizle

GECIKME_ARALIKLARI = (  # saniye; üretici geç olayı en az 30 s geriye atar
    ("zamaninda_0_30s", 0, 30),
    ("gec_30_60s", 30, 60),
    ("gec_60_300s", 60, 300),
    ("gec_300_600s", 300, 600),
    ("gec_600s_ustu", 600, None),
)


def gecikme_dagilimi(df):
    satir = df.agg(*[
        F.sum(
            F.when(
                (F.col("gecikme_s") >= alt) & (F.lit(True) if ust is None else F.col("gecikme_s") < ust),
                1,
            ).otherwise(0)
        ).alias(ad)
        for ad, alt, ust in GECIKME_ARALIKLARI
    ]).first()
    return {ad: int(satir[ad] or 0) for ad, _, _ in GECIKME_ARALIKLARI}


def pencere_toplami(spark, kok):
    son = Window.partitionBy("pencere_baslangic", "kapsam", "rota").orderBy(F.desc("batch_id"))
    metrik = (
        spark.read.format("delta").load(f"{kok}/metrik")
        .withColumn("sira", F.row_number().over(son)).filter("sira = 1")
    )
    return int(metrik.filter("kapsam = 'tumu'").agg(F.sum("istek")).first()[0] or 0)


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--deney", required=True)
    p.add_argument("--konu", required=True)
    p.add_argument("--kafka", default="kafka:29092")
    p.add_argument("--kok", default="s3a://islenmis/akis/log")
    a = p.parse_args()
    kok = f"{a.kok.rstrip('/')}/{a.deney}"

    spark = (
        SparkSession.builder.appName(f"kafka-sayim-{a.deney}")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        ham = (
            spark.read.format("kafka")
            .option("kafka.bootstrap.servers", a.kafka)
            .option("subscribe", a.konu)
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
            .select("value", "timestamp")
            .cache()
        )
        kafka_mesaj = ham.count()
        kimlikli = ham.select(
            F.sha2(F.col("value").cast("string"), 256).alias("olay_id"),
            F.col("timestamp").alias("kafka_zamani"),
        )
        tekil_mesaj = kimlikli.select("olay_id").distinct().count()

        gecerli = temizle(ham.select("value"))
        gecerli_satir = gecerli.count()
        kafka_zamani = kimlikli.groupBy("olay_id").agg(F.min("kafka_zamani").alias("kafka_zamani"))
        gecerli_tekil = (
            gecerli.dropDuplicates(["olay_id"]).join(kafka_zamani, "olay_id")
            .withColumn(
                "gecikme_s",
                F.col("kafka_zamani").cast("double") - F.col("olay_zamani").cast("double"),
            )
            .cache()
        )
        gecerli_tekil_adet = gecerli_tekil.count()
        gec_olay = gecerli_tekil.filter(F.col("gecikme_s") >= 30).count()

        temiz = spark.read.format("delta").load(f"{kok}/temiz")
        temiz_satir = temiz.count()
        temiz_tekil = temiz.select("olay_id").distinct().count()
        kaybolan = gecerli_tekil.join(temiz.select("olay_id").distinct(), "olay_id", "left_anti").cache()
        kaybolan_adet = kaybolan.count()
        fazladan = temiz.select("olay_id").distinct().join(
            gecerli_tekil.select("olay_id"), "olay_id", "left_anti"
        ).count()

        sonuc = {
            "deney": a.deney,
            "konu": a.konu,
            "kafka_mesaj": kafka_mesaj,
            "kafka_tekil_mesaj": tekil_mesaj,
            "kafka_birebir_tekrar": kafka_mesaj - tekil_mesaj,
            "gecerli_satir": gecerli_satir,
            "gecersiz_satir": kafka_mesaj - gecerli_satir,
            "gecerli_tekil": gecerli_tekil_adet,
            "gec_olay": gec_olay,
            "gecikme_dagilimi": gecikme_dagilimi(gecerli_tekil),
            "temiz_satir": temiz_satir,
            "temiz_tekil": temiz_tekil,
            "temiz_tekrar_eden": temiz_satir - temiz_tekil,
            "kaybolan": kaybolan_adet,
            "kaybolan_gecikme_dagilimi": gecikme_dagilimi(kaybolan),
            "kafkada_olmayan_temiz": fazladan,
            "pencere_toplami": pencere_toplami(spark, kok),
        }
        print("SONUC_JSON " + json.dumps(sonuc, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
