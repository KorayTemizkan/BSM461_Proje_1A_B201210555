# BSM461 · Web sunucu log analizi

**Şube 1A · Grup B201210555 · Şablon 1 · Koray Temizkan, Yüksel Çoban, Ali**

E-ticaret logları Kafka → Spark Structured Streaming → Delta ve Elasticsearch hattından geçer. Akış, 5xx hata oranı eşiğini ve rota başına ortalama yanıt süresini izler. Toplu iş, SeaweedFS’teki JSONL dosyalarını temizler, IP boyutuyla birleştirir, Parquet ve Delta’ya yazar. Son iki sorgu Türkiye saatine göre trafik yoğunluğunu ve en çok 5xx üreten rotaları gösterir.

![Projenin omurga şeması](belgeler/mimari.svg)

Grubun senaryosu ortalama 1.500, tepede 12.000 olay/s, en fazla 30 saniyede uyarı, 10 dakikaya kadar %1 geç veri, en fazla %1 sayım kaybı, 30 gün ham saklama ve p99 ≤ 2.000 ms hedefler. Bu hedefler üretim tasarımına aittir. Deneylerin veri boyutu ve koşulları ölçüm tablosundadır. [Senaryo kartı](kanit/senaryo.txt) · [Ölçümler](kanit/olcumler.csv)

## 1. Linux Mint üzerinde kurulum

Docker Engine ve Compose eklentisi gerekir. Kit, Elasticsearch ile Docker için en az 7 GB bellek ayırmayı önerir. İlk çalıştırmada konteyner imajları ve Spark bağımlılıkları indirilir. Bu makinede Docker komutları için `sudo` kullanılır.

```bash
git clone https://github.com/KorayTemizkan/BSM461_Proje_1A_B201210555.git
cd BSM461_Proje_1A_B201210555
sudo docker compose build araclar
sudo docker compose --profile arama up -d --no-build
sudo docker compose ps -a
sudo ./dogrula.sh --tam
```

`s3-kur` tamamlanınca `ham`, `islenmis` ve `tablolar` kovaları hazırdır.

**Kitten farklar.** `docker-compose.yml`’de yalnız S3 sağlık kontrolü değişti: kontrol `localhost:9333` yerine Docker ağındaki `s3:9333` adresine yapılır. `araclar/uretici.py`’ye `--kafka-anahtar ip|yol|ip-yol` seçeneği eklendi (varsayılan kitteki gibi `ip`) ve toplu üretim fonksiyonu yerel pilot için dışarıdan istemci ve bitiş günü alabilir hâle geldi; üretilen veri değişmedi. Kafka host portu 9092, S3 portu 8333, Elasticsearch portu 9200, Spark UI portu 4040’tır. Spark UI iş çalışırken görünür. Kibana isteğe bağlı `pano` profiliyle çalışır. Demo, Elasticsearch REST API’si ve Spark konsolunu kullanır.

## 2. Akışı çalıştır

Her bağımsız denemeye yeni bir deney adı ve konu verin. İki terminalde de aynı `DENEY` değerini kullanın.

```bash
DENEY=demo-01
sudo docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "web-loglari-$DENEY" --partitions 8 --replication-factor 1

sudo docker compose exec spark spark-submit is/akis_iskelet.py \
  --deney "$DENEY" --konu "web-loglari-$DENEY" \
  --es http://elasticsearch:9200 --goster
```

İkinci terminalde log üretin. `--sure` her turda yeni bir olay grubu üretir. Üreticinin toplamı uygulama tarafından eklenen tekrarları içermez.

```bash
DENEY=demo-01
sudo docker compose exec -T araclar python araclar/uretici.py \
  --grup B201210555 --sablon log --konu "web-loglari-$DENEY" \
  --kafka-anahtar ip-yol --hiz 50 --sure 10
```

İlk Spark komutunu `Ctrl+C` ile durdurduktan sonra aşağıdaki komut aynı checkpoint’ten devam eder, bekleyen veriyi işler, kaydedilen pencere sayımını gösterir ve çıkar. Sadece kayıtlı sonuçları okumak için `--rapor` kullanın.

```bash
sudo docker compose exec -T spark spark-submit is/akis_iskelet.py \
  --deney "$DENEY" --konu "web-loglari-$DENEY" \
  --es http://elasticsearch:9200 --bekleyeni-isle
```

Aynı deney, temiz olayları `s3a://islenmis/akis/log/<deney>/temiz`, pencere güncellemelerini `.../metrik` ve sorgu durumlarını `.../checkpoint` altında tutar. Bölüm içi ofset sırası, watermark ve hedef yazma garantileri raporda açıklanır. [Akış raporu](belgeler/rapor.md#8-akış-hattı-z8)

Elasticsearch indeksinde 5xx olay araması ve rota toplaması için aşağıdaki istekleri çalıştırın.

```bash
DENEY=demo-01
ES="http://localhost:9200/web-loglari-$DENEY"

curl -fsS "$ES/_count?pretty"
curl -fsS "$ES/_search?pretty" -H 'Content-Type: application/json' -d '
{
  "size": 5,
  "sort": [{"olay_zamani": "desc"}],
  "query": {"range": {"durum": {"gte": 500, "lte": 599}}}
}'
curl -fsS "$ES/_search?pretty" -H 'Content-Type: application/json' -d '
{
  "size": 0,
  "query": {"range": {"durum": {"gte": 500, "lte": 599}}},
  "aggs": {"yollar": {"terms": {"field": "yol", "size": 5}}}
}'
```

### Kontrollü geç veri ve yeniden başlatma

Önce bu pilot için yeni bir konu açın. Her Spark çağrısı kapandıktan sonra aynı deney kimliğiyle devam edin. Üretici her evrede broker onayını sayar. Spark çıktısında birikimli temiz ve pencere sayıları görünür.

```bash
DENEY=gec-pilot-01
sudo docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server localhost:9092 --create --if-not-exists \
  --topic "web-loglari-$DENEY" --partitions 8 --replication-factor 1

pilot_gonder() {
  sudo docker compose exec -T araclar python analiz/akis_pilot_veri.py "$1" \
    --kafka kafka:29092 --konu "web-loglari-$DENEY"
}
pilot_oku() {
  sudo docker compose exec -T spark spark-submit is/akis_iskelet.py \
    --deney "$DENEY" --konu "web-loglari-$DENEY" --bekleyeni-isle
}

pilot_gonder 1 && pilot_oku && pilot_oku && \
  pilot_gonder 2 && pilot_oku && pilot_gonder 3 && pilot_oku
```

Yerel pilotta sırasıyla 100, 100, 200 ve 210 temiz olay ile aynı pencere toplamları ölçüldü. Son evre sınır dışı geç veriyle stres testidir. [Yerel Kafka ve Spark çıktısı](kanit/akis-pilot.txt)

## 3. Toplu hattı çalıştır

Aşağıdaki üretici komutu yeni bir kurulum veya atılabilir ham veri içindir. `--toplu` üretimi varsayılan olarak `s3://ham/log/` altındaki eski logları siler. Toplu iş de belirtilen Parquet ve Delta hedefleri üzerine yazar. Mevcut ölçüm ya da arşivi korumak için Bölüm 5’teki yerel pilot yolunu kullanın. `--ekle` ham veriyi korur ve sonraki koşunun veri büyüklüğünü değiştirir.

```bash
sudo docker compose exec -T araclar python araclar/uretici.py \
  --grup B201210555 --sablon log --toplu 3000000 --gun 14

sudo docker compose exec -T spark spark-submit is/toplu_log.py --analiz-cikti kanit/toplu-3m
```

Ham JSONL `s3://ham/log/tarih=…/`, IP boyutu `s3://ham/boyut/log/ip_bilgisi.csv` altındadır. İki toplu hedef `s3a://islenmis/toplu-log/` ve `s3a://tablolar/toplu-log` yoluna yerel tarihe göre bölümlenir. `is/toplu_log.py --analiz-cikti <dizin>` ayrıca iki küçük sonuç CSV’si ve tarih filtreli Parquet planı üretir. Z2, Z4, Z5 ve Z10 ölçümlerinin hepsi Bölüm 4’teki `deneyler/04_toplu_3m.sh` ile alınır; Z7 deney komutları Yüksel’in rapor bölümlerinin başındadır. [Yüksel’in deneyleri](kanit/yuksel/BSM461-Yuksel-Rapor-Bolumleri.md)

## 4. Deneyleri yeniden üret

Rapordaki Z2, Z4, Z5, Z8, Z10 ve Z11 ölçümlerinin hepsi `deneyler/` altındaki betiklerle tek komutla yeniden alınır (kit çalışırken, toplam ~1,5–2 saat). Her betik çıktısını `kanit/` altına yazar; `deneyler/ozet.py` sonuçları `kanit/deney-ozeti.md`’de toplar ve `kanit/olcumler.csv`’ye ekler. Ayrıntı: [deneyler/OKU.md](deneyler/OKU.md)

```bash
sudo bash deneyler/hepsi.sh        # 00 ortam · 01 watermark · 02 yeniden başlatma · 03 bölüm kapasitesi ve tepe yük · 04 toplu 3M
sudo bash deneyler/05_spark_ui.sh  # Spark UI ekran görüntüleri için (bilgisayar başındayken)
sudo bash deneyler/06_bicim_yeniden.sh  # yalnız biçim ve dosya birleştirme ölçümlerini yeniden alır
python3 deneyler/ozet.py --doldur  # rapor ve sunumdaki ölçüm alanlarını doldurur
```

| Betik | Ölçtüğü | Kanıt |
|---|---|---|
| `01_watermark.sh` | Kart oranı, %30 ve %30 + 1 dk watermark ile sayıma girmeyen olay | `kanit/watermark-deneyi.csv`, `kanit/watermark/` |
| `02_yeniden_baslatma.sh` | `SIGKILL` sonrası aynı checkpoint’le kayıp ve çift yazım | `kanit/yeniden-baslatma.csv`, `kanit/yeniden-baslatma/` |
| `03_bolum_kapasitesi.sh` | Bir ve sekiz bölümün tüketim hızı, canlı tepe yükü | `kanit/bolum-kapasitesi/` |
| `04_toplu_3m.sh` | 3 milyon satırda kirli veri, biçim/kodek, dosya düzeni, toplu iş, broadcast kararı | `kanit/toplu-3m/`, `kanit/explain-toplu-3m.txt`, `kanit/explain-karar-deneyi.txt` |
| `06_bicim_yeniden.sh` | 04’ün tablolarıyla biçim/kodek ve dosya birleştirme süresini yeniden ölçer (ilk ölçümde okuma aşaması atlanıyordu; o çıktı `*-ilk.txt`) | `kanit/toplu-3m/bicim-olcumu.txt`, `kanit/toplu-3m/dosya-birlestirme.txt` |

## 5. Tarihi sabitlenmiş 10.000 satırlık ilk pilotu yeniden üret

Bu yol Docker verisinden ayrı bir dizin açar. Yerel Spark koşusu için Java 17 ve Python gerekir. `PYSPARK_PYTHON` Spark’ın sanal ortam Python’unu kullanmasını sağlar.

```bash
python3 -m venv /tmp/bsm461-venv
source /tmp/bsm461-venv/bin/activate
python -m pip install pyspark==3.5.3 matplotlib

PILOT=$(mktemp -d)/pilot
python analiz/pilot_veri.py "$PILOT" --bitis 2026-11-18
PYSPARK_PYTHON=python spark-submit --master 'local[2]' \
  --repositories https://repo.maven.apache.org/maven2 \
  --packages io.delta:delta-spark_2.12:3.2.1 \
  --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
  --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
  --conf spark.sql.shuffle.partitions=8 \
  --conf spark.databricks.delta.snapshotPartitions=4 \
  is/toplu_log.py --ham "$PILOT/ham/log" \
  --ip-bilgisi "$PILOT/ham/boyut/log/ip_bilgisi.csv" \
  --parquet "$PILOT/parquet" --delta "$PILOT/delta" --analiz-cikti "$PILOT/sonuc"

python analiz/grafikler.py "$PILOT/sonuc" "$PILOT/sonuc"
python analiz/kapasite.py
```

Kalite ayrımı `$PILOT/veri-kalitesi.csv`, sonuçlar ve iki PNG `$PILOT/sonuc` altındadır. Pilot, Yüksel’in deneyiyle aynı UTC bitiş gününü ve grup tohumunu kullanır.

## 6. Rapor, sunum ve kanıtlar

- [Düzenlenebilir rapor](belgeler/rapor.md) · [Düzenlenebilir sunum](belgeler/sunum.md)
- [Ölçümler](kanit/olcumler.csv) · [Deney özeti](kanit/deney-ozeti.md) · [Kapasite hesabı](kanit/kapasite.csv) · [Kırılma kanıtı](kanit/kirilma-deneyi.txt) · [Ortam](kanit/ortam.png)
- [Watermark deneyi](kanit/watermark-deneyi.csv) · [Yeniden başlatma](kanit/yeniden-baslatma.csv) · [Bölüm kapasitesi](kanit/bolum-kapasitesi/)
- [Toplu planlar](kanit/explain-toplu-3m.txt) · [Performans kararı](kanit/explain-karar-deneyi.txt) · [Spark UI](kanit/spark-ui-gorev-dagilimi.png)
- [Veri kalitesi](kanit/toplu-3m/veri-kalitesi.csv) · [Saatlik trafik](kanit/toplu-3m/saatlik-trafik.png) · [Rota başına 5xx](kanit/toplu-3m/rota-5xx.png)
- 10.000 satırlık ilk pilot: [plan](kanit/explain-toplu.txt) · [kalite](kanit/veri-kalitesi.csv) · [grafikler](kanit/saatlik-trafik.png) · [akış pilotu](kanit/akis-pilot.csv)

Depoda kayıtlı PDF’ler Kasım inceleme kopyalarıdır. SABIS’e yüklenecek PDF’ler güncel Markdown kaynaklarından üretilir. Önce [teslim adımlarını](deneyler/OKU.md#teslim-günü-11-aralık-2359dan-önce) izleyip `git rev-parse teslim` çıktısını rapor kapağına yazın. Sonra Linux Mint’te bir Python sanal ortamıyla PDF’leri üretin.

```bash
python3 -m venv /tmp/bsm461-pdf-venv
/tmp/bsm461-pdf-venv/bin/python -m pip install Markdown weasyprint
/tmp/bsm461-pdf-venv/bin/python belgeler/pdf_uret.py
```

Betik, raporda doldurulmamış ⟪…⟫ alanı ya da eksik görsel varsa durur. Çıktılar `belgeler/` altında, yönergenin istediği dosya adlarıyla oluşur.

Yerel geliştirmeyi durdurmak için `sudo docker compose stop` kullanın. Kit tek Kafka brokerı, tek SeaweedFS düğümü, yerel Spark ve güvenliği kapalı tek Elasticsearch düğümü çalıştırır. Gerçek istemci kayıtlarını bu kurulumda kullanmayın.
