"""Akışın temizleme sorgusunun Kafka'dan sürdürülebilir okuma hızını ölçer (Z8 bölüm sayısı, Z11 tepe yük).

Konuda önceden biriktirilmiş olayları, akışla aynı temizleme + tekilleştirme + Delta yazımı
(`akis_iskelet`) ile `availableNow` tetiğinde eritir. Her mikro-yığının girdi satırı ve süresi
Spark'ın ilerleme raporundan (`recentProgress`) alınır; ilk yığın ısınma sayılıp dışarıda bırakılır.

    spark-submit is/deney_tuketim_hizi.py --deney bk-p1-1203 --konu web-loglari-bk-p1-1203
"""
import argparse
import json
from statistics import median

from pyspark.sql import SparkSession

from akis_iskelet import delta_ekle, kafka_oku, temizle


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--deney", required=True)
    p.add_argument("--konu", required=True)
    p.add_argument("--kafka", default="kafka:29092")
    p.add_argument("--kok", default="s3a://islenmis/akis/log")
    p.add_argument("--watermark", default="10 minutes")
    p.add_argument("--batch-limit", type=int, default=30000, help="mikro-yığın başına en çok ofset")
    a = p.parse_args()
    kok = f"{a.kok.rstrip('/')}/{a.deney}"

    spark = (
        SparkSession.builder.appName(f"tuketim-hizi-{a.deney}")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.databricks.delta.snapshotPartitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    try:
        ham = kafka_oku(spark, a)
        gecerli = temizle(ham)
        temiz_yol = f"{kok}/temiz"
        spark.createDataFrame([], gecerli.schema).write.format("delta").mode("ignore").save(temiz_yol)

        def yaz(df, batch_id):
            df = df.persist()
            try:
                if df.count():
                    delta_ekle(df, temiz_yol, f"{a.deney}-temiz", batch_id)
            finally:
                df.unpersist()

        sorgu = (
            gecerli.withWatermark("olay_zamani", a.watermark)
            .dropDuplicatesWithinWatermark(["olay_id"]).writeStream
            .queryName("tuketim-hizi").outputMode("append").foreachBatch(yaz)
            .option("checkpointLocation", f"{kok}/checkpoint/temiz")
            .trigger(availableNow=True).start()
        )
        sorgu.awaitTermination()

        yiginlar = []
        for ilerleme in sorgu.recentProgress:
            satir = int(ilerleme.get("numInputRows") or 0)
            sure_ms = int((ilerleme.get("durationMs") or {}).get("triggerExecution") or 0)
            if satir and sure_ms:
                yiginlar.append({"batch": ilerleme.get("batchId"), "satir": satir, "sure_ms": sure_ms,
                                 "olay_s": round(satir / (sure_ms / 1000), 1)})
        if not yiginlar:
            raise RuntimeError("Hiç mikro-yığın işlenmedi: konu boş mu?")
        # İlk yığın ısınmadır; birikimin sonundaki kısmi yığın da kapasiteyi değil sabit yığın
        # maliyetini ölçer. Hız yalnız tam yığınlardan, toplam olay ÷ toplam süre olarak alınır.
        olculen = [y for y in yiginlar[1:] if y["satir"] >= 0.9 * a.batch_limit] or yiginlar[1:] or yiginlar
        toplam_satir = sum(y["satir"] for y in olculen)
        toplam_ms = sum(y["sure_ms"] for y in olculen)
        bolum = 0
        for ilerleme in sorgu.recentProgress:
            for kaynak in ilerleme.get("sources") or []:
                bitis = kaynak.get("endOffset")
                bitis = json.loads(bitis) if isinstance(bitis, str) else bitis
                if isinstance(bitis, dict) and a.konu in bitis:
                    bolum = max(bolum, len(bitis[a.konu]))
        sonuc = {
            "deney": a.deney,
            "konu": a.konu,
            "kafka_bolum": int(bolum),
            "spark_paralellik": spark.sparkContext.defaultParallelism,
            "batch_limit": a.batch_limit,
            "yigin_sayisi": len(yiginlar),
            "olculen_yigin": len(olculen),
            "olculen_satir": toplam_satir,
            "ortalama_olay_s": round(toplam_satir / (toplam_ms / 1000), 1),
            "ortanca_olay_s": round(median(y["olay_s"] for y in olculen), 1),
            "en_uzun_yigin_ms": max(y["sure_ms"] for y in olculen),
            "yiginlar": yiginlar,
        }
        print("SONUC_JSON " + json.dumps(sonuc, ensure_ascii=False), flush=True)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
