# BSM461 Büyük Veriye Giriş

## Web sunucu log analizi

**Şube 1A · Grup B201210555**

**Üyeler**  
Koray Temizkan (B231210010) · Yüksel Çoban (B231210084) · Ali Elhüseyin (B201210555)

**Şablon**  
Şablon 1 · Web sunucu log analizi ve pano

**Senaryo**  
Bir e-ticaret sitesi saniyede ortalama 1.500, tepe saatte 12.000 istek alır. Akış uyarısı en fazla 30 saniyede çıkmalıdır. Olayların %1’i en fazla 10 dakika geç gelir. Geçlikten kaynaklanan sayım kaybı en fazla %1, ham veri saklama süresi 30 gün ve servis sorgusu p99 sınırı 2.000 ms’dir. [Grubun senaryo kartı](../kanit/senaryo.txt)

**Depo**  
[BSM461_Proje_1A_B201210555](https://github.com/KorayTemizkan/BSM461_Proje_1A_B201210555)

**Teslim commit’i**  
`⟪teslim commit kimliği⟫` (`git rev-parse teslim`)

<!-- sayfa -->

## 2. Özet

**Sorularımız**

| Tür | Soru | Cevaplayan |
|---|---|---|
| Akış 1 · eşik | Son 20 saniyelik pencerede 5xx oranı %10’u aştı mı? | `is/akis_iskelet.py`, uyarı sorgusu |
| Akış 2 · sıralama | Son pencerede hangi rota en yavaş (ortalama `sure_ms`)? | `is/akis_iskelet.py`, rota sorgusu |
| Toplu 1 · eğilim | Türkiye saatine göre trafik gün içinde nasıl değişiyor? | `is/toplu_log.py`, Şekil 4 |
| Toplu 2 · sıralama | En çok 5xx hatası hangi rotalarda oluşuyor? | `is/toplu_log.py`, Şekil 5 |

E-ticaret web loglarını iki koldan işledik. Akışta Kafka’dan gelen logları Spark ile temizleyip Delta’ya yazdık, Elasticsearch’e indeksledik ve 20 saniyelik pencerelerde 5xx oranı ile rota başına ortalama yanıt süresini hesapladık. Toplu hatta S3’teki 14 günlük 3.000.000 satırlık JSONL verisini temizleyip IP boyutuyla birleştirdik. Parquet ve Delta çıktılarından Türkiye saatine göre trafik yoğunluğunu ve en fazla 5xx üreten rotaları inceledik.

**En önemli üç bulgu**

1. Canlı üzerine yazma kesintisinden sonra Delta sürüm 0’daki 1.000 satırı korudu. Normal Parquet hedefi Spark’ta şema çıkarımı hatası verdi.
2. Aynı sürede ve %30 geç veriyle sayılması gereken olaylardan 10 dakikalık watermark %0, 1 dakikalık watermark %26,07 kaybetti. Kart oranında kayıp %0 oldu; sınır %1’dir.
3. 14 günlük veride en yoğun saat 238.843 istekle 22.00–22.59 oldu. 5xx oranı ilk 10 rotada %6,34–%6,46 aralığındaydı. Trafiğin %38,5’ini alan `/urun/{id}`, hata adedinde ilk sıradaydı.

Yerel deneyler ve senaryo hesabı, sırasıyla prototipin davranışını ve üretim ölçeğini gösterir. Girdiler ve ölçüm bağlamları ortak CSV’de yer alır. [Ölçüm tablosu](../kanit/olcumler.csv)

<!-- sayfa -->

## 3. Mimari ve garanti tablosu (Z0)

![Web logu omurga şeması](mimari.svg)

**Şekil 1.** Docker Compose üzerinde akış, servis ve bağımsız ham dosya üretiminden başlayan toplu hat. Kesikli oklar akışın Delta ve konsol yan çıkışlarını gösterir.

Sentetik kaynak aynı grup koduyla iki kipte çalışır. Toplu kip S3’e doğrudan ham JSONL ve IP boyutu yazar. Akış kipi Kafka’ya yazar. Spark’ın akış temizleme sorgusu Delta’ya ve seçiliyse Elasticsearch’e olay yazar. Pencere sorgusu temiz Delta tablosunu tüketir. S3’teki ham JSONL yolunu toplu üretici besler. Kafka’dan S3’e kesintisiz ham arşivleme üretim tasarımında ayrıca kurulmalıdır. [Compose](../docker-compose.yml) · [Üretici](../araclar/uretici.py) · [Akış](../is/akis_iskelet.py)

**Tablo 1.** Ok bazında kopya, sıra ve kesinti davranışı.

| Ok | Kitte kopya ve sıra | Ağ bölünmesi veya erişim kaybı | Üretim kararı |
|---|---|---|---|
| Kaynak → Python üretici | Olay süreç belleğinde. Genel sıra garantisi yok. | Süreç kapanırsa gönderilmemiş olay kalıcı olmaz. | Yerel kalıcı kuyruk ve kaynak olay kimliği. |
| Üretici → Kafka | Bir broker ve bir kopya. Sıra bölüm ofseti içinde. | `acks=all` mevcut ISR’yi onaylatır. Tek broker erişilemezse yazım kesilir. | Üç broker, üç kopya, `min.insync.replicas=2`, TLS ve kimlik doğrulama. |
| Kafka → Spark temizleme | Kafka tek kopya. Spark bölüm ofsetini izler. Spark çıktısında küresel sıra yok. | Broker yokken okuma durur veya hata verir. Ofset artık mevcut değilse `failOnDataLoss=true` işi durdurur. | Kayıp ofset alarmı, tüketim gecikmesi takibi ve yeniden okuma için saklama payı. |
| Üretici → SeaweedFS ham depo | Tek düğüm. JSONL içinde yazım sırası var, dosyalar arasında garanti yok. | Başarılı `PUT` alan nesne görünür. Çok dosyalı üretim yarıda kalabilir. | Çoğaltılmış nesne deposu, yazım kontrolü ve tamamlanmış giriş manifesti. |
| Ham S3 → Spark toplu | Kaynak nesne tek kopya. Spark dosyalar arasında sıra vermez. | Okuma başarısız olursa giriş düzeldikten sonra iş yeniden çalıştırılır. | Sabit girdi manifesti ve yeniden deneme. |
| Spark toplu → S3 Parquet/Delta | Tek depolama kopyası. Delta commit sırası var. Parquet satır ve dosya sırası belirsiz. | Normal Parquet üzerine yazma yarım kalabilir. Önceki Delta commit’i, depo erişimi geri gelince okunabilir. | Sürüm yayımlama için Delta. Normal Parquet tüketicileri için değişmez hedef ve manifest. |
| Spark ↔ S3 Delta ve checkpoint | Tek depolama kopyası. Delta commit ve sorgu mikro-yığın kimliği sıralı. | Delta/checkpoint erişimi kesilince Spark ilerleyemez. Depo ve aynı checkpoint sağlamsa tekrar yürütür. | Dayanıklı depolama ve her sorguya ayrı checkpoint. Her hedef için idempotent yazma. |
| Spark → Elasticsearch | Bir birincil shard, sıfır replika. Belge yazımında genel sıra garantisi yok. | Bulk çağrısı hata verirse yığın yeniden denenebilir. Delta commit’i daha önce tamamlanmış olabilir. | Replikalı indeks, kararlı `_id` ile yeniden yazım, toplu yazma hatası ve gecikme alarmı. |
| Spark → konsol | Kalıcı uyarı deposu yok. Pencere için birden çok güncelleme çıkabilir. | Süreç veya çıktı istemcisi kesilirse uyarı görünürlüğü kaybolabilir. | Pencere kimliğiyle idempotent, dayanıklı bildirim kuyruğu. |
| Elasticsearch → REST | REST yanıtı tek shard’dan gelir. Sorgu sırası istekte belirlenir. | ES erişilemezse sorgu başarısız olur. | Zaman aşımı ve kullanıcıya görünür hata. |
| Spark toplu özet → grafik | CSV yerel diskte tek kopyadır. Sıra sorguda belirlenir. | Tamamlanmış CSV üzerinden çevrimdışı grafik üretilebilir. | CSV ve şekiller birlikte sürümlenir. |

Spark Compose’da yerel kipte çalışır. Kafka, SeaweedFS ve Elasticsearch aynı bilgisayarda tek düğümdür. Geliştirme ayarları Kafka’da PLAINTEXT, Elasticsearch’te güvenlik kapalıdır. Disk, ağ ve süreç arızaları bağımsız hata alanlarına dağıtılmamıştır. [Kafka tasarımı](https://kafka.apache.org/40/design/design/) · [Delta akış işlemleri](https://docs.delta.io/delta-streaming/)

## 4. Ölçek ve eşik kararı (Z1)

Kafka örneğindeki 100 JSON değeri UTF-8 olarak toplam 17.647 bayttır. Olay başına ortalama **176,47 bayt** ölçtük. En küçük olay 144, en büyük olay 197 bayttır. Satır sonu dahil JSONL depolama karşılığı 177,47 bayt/olaydır. 30 günlük ham hacim `ortalama olay/s × 86.400 s/gün × 30 gün × 177,47 bayt/olay` ile hesaplandı. Parquet tahmini, Yüksel’in aynı 9.959 temiz satır için ölçtüğü Zstandard/JSON oranı `150.036 / 1.852.908 ≈ %8,10` ile ölçeklendi. [Kafka örneği](../kanit/log-ornekleri.jsonl) · [Kapasite hesabı](../kanit/kapasite.csv) · [Biçim ölçümü](../kanit/yuksel/BSM461-Yuksel-Rapor-Bolumleri.md)

**Tablo 2.** Ortalama hızdan saklama, sekiz kat tepe hızından giriş hesabı. GB ve MB ondalıktır. Çoğaltma, Kafka/HTTP ek yükü, checkpoint, indeks ve geçici dosyalar hariçtir.

| Ölçek | Ortalama / tepe (olay/s) | Olay/gün | 30 gün ham JSONL | 30 gün Zstd Parquet tahmini | Tepede JSON (MB/s) |
|---|---:|---:|---:|---:|---:|
| 1× | 1.500 / 12.000 | 129,6 milyon | 690,00 GB | 55,87 GB | 2,118 |
| 10× | 15.000 / 120.000 | 1,296 milyar | 6,90 TB | 558,72 GB | 21,176 |
| 100× | 150.000 / 1.200.000 | 12,96 milyar | 69,00 TB | 5,59 TB | 211,764 |

Arşivi ortalama hızla, Kafka ve Spark tüketim kapasitesini 30 saniye uyarı hedefi nedeniyle tepe hızla planlarız. Pilot gününde proje diskinde yaklaşık 183 GB kullanılabilir alan vardı. 690 GB ham saklama gereksinimi bu alanı aşıyor. Zstandard tahmini pilot temiz verisinden gelir; 3 milyon satırlık ölçümde aynı oran %6,1 çıktı (Bölüm 5). Arşive dönüştürülecek ham kayıtların sütun dağılımı, dosya boyutu ve veri kaybı olmadan yeniden okunabilirliği üretim verisinde doğrulanmalıdır. [Yerel ortam ölçümü](../kanit/pilot-ortam.txt)

İlk öngörülen darboğaz Spark’ın Kafka okuması. Tepe yük beş saniyede 60.000 olay getirir. Mevcut `maxOffsetsPerTrigger=20000`, beş saniyelik hedef ritminde yaklaşık 4.000 olay/s okuma bütçesi verir. Bu bütçe sağlanırken tepede her beş saniyede yaklaşık 40.000 olay fark birikir. Uyarı kaydında bazı yığınlar beş saniyeyi de aştı. Bu, yapılandırma hesabı ve darboğaz hipotezidir. Bileşenlerin gerçek sürdürülebilir tepe hızını ayrı yük testi belirler. [Akış yapılandırması](../is/akis_iskelet.py) · [Uyarı günlüğü](../kanit/uyari-akis.log)

**H1 eşik tablosuna göre karar.** Tablo 2’deki hacimleri H1 ders notundaki “Tek makine 2026’da nereye kadar gider?” tablosuna yerleştirdik:

**Tablo 3.** Hacmin H1 eşik bantlarındaki yeri.

| Ölçek | 30 gün ham JSONL → H1 bandı | 30 gün Zstd Parquet → H1 bandı | Hacme göre sonuç |
|---|---|---|---|
| 1× | 690 GB → *500 GB – birkaç TB:* tek sunucuda mümkün ama zorlanır, “ölçün, karar verin” | 55,87 GB → *10–100 GB:* DuckDB/Polars ile tek makine | Tek güçlü sunucu yeterli olabilir |
| 10× | 6,90 TB → *birkaç TB üstü, sürekli büyüyor:* dağıtık | 558,72 GB → *500 GB – birkaç TB:* zorlanır | Dağıtık depolama gerekir |
| 100× | 69 TB → dağıtık | 5,59 TB → dağıtık | Dağıtık depolama ve işleme gerekir |

1× ölçekte hacim tek başına dağıtık sistemi zorunlu kılmıyor: analiz Parquet üzerinden yapıldığında okunan veri 56 GB’dır ve tablonun tek makine bandındadır. Pilot dizüstündeki 183 GB boş alanın 690 GB’ı taşımaması bir donanım sınırıdır; birkaç TB diskli tek bir sunucu bu hacmi saklar. Bizi 1×’te dağıtık mimariye götüren hacim değil, H1’deki üç darboğazdan **aktarım** ve **hesaplama** ile garanti gereksinimidir: (1) tepede 12.000 olay/s her beş saniyede 60.000 olay demektir ve mevcut tek tüketici bütçesi bunun üçte birini okur; (2) 30 saniyelik uyarı hedefi, geriden gelen ofsetlerin paralel tüketicilerle eritilmesini gerektirir; (3) tek makine tek hata noktasıdır, Bölüm 11’deki broker kesintisi deneyinde tek broker durunca istemci hiçbir bölümün bilgisine erişemedi; broker geri gelene kadar akış kesildi. Bu nedenle 1×’te depolamayı tek nesne deposunda tutup akış katmanını (Kafka ve Spark) dağıtık kurmayı, 10× ve üstünde depolamayı da dağıtmayı seçtik. Tablonun 1× için dediği gibi bu karar ölçüme dayanmalıdır: Bölüm 8’de tek Kafka bölümünden beslenen akışın 1.690 olay/s işlediğini ölçtük. Tepedeki 12.000 olay/s için en az 8 paralel tüketici gerekir; ama tek bilgisayarda 8 bölüm bile yalnız 3.112 olay/s işledi, tepe hızının %26 kadarı. Tepe yükü tek makinenin işleme gücünü aşar; akış katmanı 1×’te de dağıtık olmalıdır.

- **1×** için replikalı Kafka, ayrı Spark yürütücüleri, çoğaltılmış nesne deposu ve Elasticsearch öneriyoruz. Kafka’da tepeyi emen kuyruk, Spark’ta 30 saniye hedefi için geriden gelen ofsetleri eritme payı gerekir.
- **10×** için Kafka bölüm sayısı ve Spark paralelliği ölçülen bölüm yüküne göre artırılır. Arşiv ayrı nesne deposunda, Elastic indeksleri zaman bazında döndürülür. Toplu iş ile akış ayrı kaynak havuzlarına alınır.
- **100×** için birden çok broker ve hata alanı, ayrıştırılmış işlem kümeleri ve bağımsız servis kapasitesi gerekir. 211,764 MB/s yalnız veri gövdesidir. Varsayımsal 1 Gbit/s bağlantının 125 MB/s teorik sınırını bile aşar. Bölüm, disk ve ağ kapasitesi sıkıştırma ve replikasyon dahil ölçülür.

## 5. Depolama (Z2, Z4, Z7)

### Dosya biçimi ve nesne düzeni

Biçim ölçümünü yönergedeki büyüklükte, 14 günlük 3 milyon olaydan çıkan 2.988.220 temiz satırla yaptık (`is/toplu_bicim_olcumu.py`). Her seçenek tek dosya olarak yazıldı, her biçimde aynı “rota başına 5xx” sorgusu çalıştı; bir ısınmadan sonra üç süre alındı. Her ölçümde dosya yeniden okunup sorgu baştan kuruldu. İlk ölçümümüzde aynı DataFrame tekrar çalıştırıldığı için Spark ilk koşunun shuffle çıktısını yeniden kullanmış ve okuma aşamasını atlamıştı: 556 MB’lık JSON ile 34 MB’lık Parquet aynı sürede (yaklaşık 70 ms) bitiyor görünüyordu. Yüksel’in 10.000 satırlık pilotundaki süreler de aynı betikle ölçüldüğü için geçersizdir; ölçüm tablosunda `geçersiz` olarak işaretlendi, pilotun dosya boyutları geçerlidir. Tablo 4 düzeltilmiş ölçümdür ve okumayı da içerir. Bütün biçimlerde sonuç eşleşti. [Biçim ölçümü](../kanit/toplu-3m/bicim-olcumu.txt) · [İlk, hatalı ölçüm](../kanit/toplu-3m/bicim-olcumu-ilk.txt)

**Tablo 4.** Aynı veri ve sorguda biçim karşılaştırması.

| Biçim | Dosya boyutu (MB) | JSON’a oranı | Ortanca sorgu (ms) |
|---|---:|---:|---:|
| Sıkıştırılmamış JSON | 556,0 | %100 | 7.148,0 |
| Parquet Snappy | 40,6 | %7,3 | 836,1 |
| Parquet Zstandard | 33,9 | %6,1 | 1.067,8 |
| Parquet Gzip | 34,1 | %6,1 | 608,1 |

En küçük dosya: Parquet Zstandard (JSON boyutunun %6,1 kadarı). Sorgu JSON’da 4,5–8,1 s, Parquet kodeklerinde 0,5–2,4 s sürdü; JSON’un ortanca süresi (7.148,0 ms) Parquet ortancalarının 6,7–11,8 katı. Kodekler arasındaki fark ise koşudan koşuya oynamanın içinde kaldı (Snappy 496–2.382 ms, Zstandard 948–2.160 ms, Gzip 511–621 ms); üç tekrarla kodeklerin okuma hızını ayırt edemiyoruz. Parquet’in kazancı iki yerden gelir: sütunlu düzende sorgu yalnız `rota` ve `durum` sütunlarını okur (`ReadSchema`), aynı türden değerler yan yana durduğu için de daha iyi sıkışır. Yüksel’in 10.000 satırlık ilk pilotunda da en küçük dosya Zstandard’dı (150.036 bayt). Ana toplu iş kodeği Spark’ın varsayılanına (Snappy) bırakır. Arşiv için Zstandard’ı seçiyoruz: üç kodek içinde en küçük dosyayı o verdi (sonraki Gzip, %0,6 büyük); okuma süreleri bu ölçümde ayırt edilemediği için karar boyuta dayanıyor. Ham dosyalar `s3://ham/log/tarih=…/` altında, IP boyutu `s3://ham/boyut/log/ip_bilgisi.csv` yolunda durur. İşlenmiş Parquet `s3a://islenmis/toplu-log/`, Delta `s3a://tablolar/toplu-log` yoluna Türkiye saatine göre tarih sütunuyla bölümlenir.

S3’te ham veri gün başına bir dosyadır: 14 günde 14 dosya, ortalama 38,6 MB. Toplu iş Parquet’i `tarih=` sütunuyla bölümler, çünkü iki sorumuz ve tarih filtreli sorgular gün sınırıyla okur; Spark yalnız seçilen günün dizinini listeler (`PartitionFilters`). Bu düzende 120 Parquet dosyası oluştu, ortalama 418,4 KiB. Dosyaları tarihe göre yeniden dağıtınca 15 dosyaya indi (ortalama 2.840,5 KiB); her koşuda yeniden okunan aynı 5xx sorgusunun ortanca süresi 8.032,0 ms’den 2.294,9 ms’ye indi (koşular önce 4,6–22,6 s, sonra 1,6–3,4 s; iki düzenin aralıkları örtüşmedi). Birleştirme hem nesne sayısını hem sorgu süresini azalttı; üretimde gün kapanınca o günün dosyalarını birleştiren bir adım (Delta’da `OPTIMIZE`) çalıştırırız. Kitteki toplu iş bu adımı içermez. Yüksel’in 10.000 satırlık pilotunda da 64 dosya 8’e inmişti. [Dosya birleştirme](../kanit/toplu-3m/dosya-birlestirme.txt) Yayımlama hedefi olarak Delta kullanmak, çok dosyalı Parquet üzerine yazımının kesinti riskini azaltır. [Canlı kesinti](../kanit/yuksel/delta-parquet-canli-kesinti.txt)

**Nesne deposunun HDFS’e göre bedeli.** S3’te gerçek dizin yoktur; “klasör” anahtar önekinden oluşur. Spark bir tabloyu okumadan önce öneki listeler. 120 dosyalık düzende bu listeleme ve her nesneyi ayrı açma, 15 dosyalık düzene göre 8,0 kat fazla istek demektir; 30 günlük saklamada bu sayı büyür. İkinci bedel atomik yeniden adlandırmanın olmamasıdır. HDFS’te iş çıktıyı geçici dizine yazıp tek bir `rename` ile yayımlar. S3’te yeniden adlandırma kopyala-sil olarak dosya dosya yapılır. Yarıda kalan iş, eski dosyaların bir kısmı silinmiş, yenilerin bir kısmı yazılmış bir dizin bırakabilir. Okuyucu bu dizini tutarlı bir sonuç sanarak okur ya da Bölüm 11’deki gibi hiç okuyamaz. Delta, hangi dosyaların geçerli olduğunu `_delta_log` içindeki tek commit dosyasıyla belirlediği için bu sorunu ortadan kaldırır (Z7).

### Delta tablo biçimi

Bir Delta deney tablosunda belirli bir güne ait 1.328 satır silindi. `versionAsOf=0` 9.959 satırı, güncel sürüm 1 ise 8.631 satırı döndürdü. Ayrı bir çalışmada kasıtlı görev hatası sonrası `DESCRIBE HISTORY` yalnız ilk commit’i gösterdi ve 9.959 satır hâlâ okunabildi. Canlı terminal kesintisindeki sonuç Bölüm 11’de inceleniyor. [Zaman yolculuğu](../kanit/yuksel/delta-zaman-yolculugu.txt) · [Kasıtlı hata](../kanit/yuksel/delta-atomik-yazma.txt)

## 6. Bölümleme, çoğaltma ve tutarlılık (Z3)

Koray, aynı 50.000 sentetik olay üzerinde Python üreticisinin `librdkafka` istemcisinde boş olmayan anahtarlar için kullanılan CRC32 dağılımını sekiz bölüm için benzetti. En büyük tek anahtar toplamın **IP**’de %16,30’u, **yol**’da %5,27’si, **IP–yol**’da %0,88’iydi. **IP** anahtarında en dolu bölüm ortalamanın 1,7202 katı, **yol** anahtarında 2,0685 katı, **IP–yol** anahtarında 1,3238 katıydı. H3 ders notunun ölçütüne göre en dolu bölüm ortalamanın 1,5 katını aşıyorsa sıcak nokta vardır: IP (1,72) ve yol (2,07) anahtarları bu sınırı aşar, IP–yol (1,32) aşmaz. IP–yol seçimi ölçülen sıcak bölümü bu yüzden ortadan kaldırdı. Aynı IP’nin farklı yolları farklı bölümlere dağılabileceği için IP genelinde sıra beklenmez. Sıra yalnız bölüm ofsetinde geçerlidir. [Kafka bölümleme ölçümü](../kanit/kafka-bolumleme.csv) · [Ölçüm kodu](../araclar/log_bolum_olc.py) · [librdkafka yapılandırması](https://github.com/confluentinc/librdkafka/blob/v2.6.1/CONFIGURATION.md)

Yerel kitte tek Kafka kopyası vardır. Üretimde üç kopya ve en az iki eşzamanlı replika isteyen `acks=all` tercihinde azınlık tarafında yazım durur. Bölünmede tutarlılığı, bölünme dışında ek onay gecikmesini kabul ederek tutarlılığı tercih eden bu **Kafka yazma yolu** PACELC açısından PC/EC eğilimindedir. Elasticsearch araması yenilemeden sonra yeni belgeleri görür. Birincil shard ve replika planı Tablo 1’dedir. Bileşenler farklı takas yapar, ama sistemin seçimi tektir:

**Tablo 5.** Bileşen ve sistem düzeyinde PACELC.

| Bileşen | Bölünmede (P) | Normalde (E) | Gerekçe |
|---|---|---|---|
| Kafka yazma yolu | C | C | `acks=all` ve en az iki eşzamanlı kopya; azınlık tarafı yazmayı reddeder, her yazım ek onay gecikmesi öder |
| Spark → Delta | C | C | Okuyucu yalnız `_delta_log`’a commit edilmiş sürümü görür; yarım yazım görünmez (Bölüm 11, Deney 1) |
| Elasticsearch | C (yazma) | L | Ana düğüm seçilemeyen taraf yazmayı kabul etmez; normalde yenileme aralığı boyunca yeni belge görünmez, aramayı hızlı tutmak için bu gecikme kabul edilir |
| **Sistem** | **C** | **L (yalnız servis katmanında)** | Sayım kaybı sınırı %1 olduğu için bölünmede veri kaybetmek yerine beklemeyi seçtik; pano birkaç saniye eski veri gösterebilir |

Sistem düzeyinde **tutarlılığı (C) seçtik**: bölünmede uyarı geç gelebilir ama yanlış ya da eksik sayımla gelmez. Normal günde takası yalnız servis katmanında gecikme lehine yapıyoruz; p99 2.000 ms sınırı bu birkaç saniyelik bayatlığı tolere eder. [Kafka tasarımı](https://kafka.apache.org/40/design/design/) · [Elasticsearch yenileme](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/near-real-time.html)

**Bir olay iki kez gelirse?** Üretici idempotentliği broker’a aynı gönderim denemesinden doğan kopyaları önler, ama uygulamanın bilerek tekrar gönderdiği aynı JSON ayrı bir Kafka mesajıdır. Bunları saydık: toplu üretici 3 milyon satırın içine 5.769 tekrar yazdı, toplu iş şemaya alınan bütün alanlara göre `dropDuplicates()` ile 5.769 satırı ayıkladı. Akışta kart oranlı watermark koşusunda Kafka’da 42 birebir tekrar vardı; Spark ham JSON’un SHA-256 kimliğini watermark içinde tekilleştirdiği için temiz tabloda iki kez yazılan olay 0 oldu. Tekilleştirme olmasaydı sayımlar bu kadar şişerdi. Gerçek log için kaynakta açık bir olay kimliği kullanılırsa aynı içerikli bağımsız istekleri ayırmak mümkün olur. [Üretici](../araclar/uretici.py) · [Toplu iş](../is/toplu_log.py) · [Akış](../is/akis_iskelet.py)

## 7. Toplu Spark hattı (Z5)

Ham şemayla okuma, tekrar ayıklama ve zaman/durum/bayt/süre doğrulaması yapılır. Spark temiz logları IP bilgi tablosuyla sol `broadcast` birleştirir. Boyut tarafı IP başına gruplanır. Birden çok çelişen boyut eşleşmesi veya eşleşme yokluğu `belirsiz` olarak kalır. 14 günlük 3.000.000 ham satırdan işlenmiş satır sayısı birleşimden önce ve sonra 2.988.220 oldu; iş 2,6 dakikada bitti. [Toplu iş çıktısı ve planlar](../kanit/explain-toplu-3m.txt) · [Toplu iş](../is/toplu_log.py) · [10.000 satırlık ilk pilot](../kanit/toplu-pilot.txt)

Birleştirme planında olay alanları üzerinden `hashpartitioning`, aynı logun kopyalarını aynı bölüme getirir. Boyut tarafındaki iki `Exchange`, önce eşit IP/ülke/kurum kayıtlarını ayıklar, sonra her IP için boyut seçeneklerini toplar. `BroadcastExchange` küçük sağ tabloyu dağıtır ve `BroadcastHashJoin LeftOuter BuildRight` log tarafını birleştirme anahtarına göre yeniden dağıtmadan eşler. Planın önbellek ve uyarlamalı yürütme görünümlerinde aynı alt ağaç birden çok kez görünebilir.

**Map, shuffle, reduce.** Map tarafı her dosyayı ayrı görevde okur, satırları doğrular, IP tablosuyla eşler ve kısmi sayım yapar. Shuffle iki yerde kaçınılmazdır: `dropDuplicates()` ve `groupBy(saat_tr)` / `groupBy(rota)`. Aynı tekrarın ya da aynı rotanın satırları farklı dosyalarda durur; doğru sonuç için tek bir görevde buluşmaları gerekir. Reduce tarafı son `HashAggregate` ile toplamları üretir. Join’deki shuffle ise kaçınılabilir olduğu için broadcast ile kaldırıldı (aşağıdaki performans kararı). [Birleştirme planı](../kanit/explain-toplu-3m.txt) · [Pilot planı](../kanit/explain-toplu.txt)

Tarih filtreli Parquet planında `PartitionFilters` gün bölümünü seçer. `PushedFilters` durum aralığını okuyucuya iter. `ReadSchema` rota ve durum sütunlarını okur. Her bölümde `HashAggregate` kısmi rota sayısı çıkarır. `Exchange hashpartitioning(rota, 8)` aynı rotanın kısmi sonuçlarını aynı yürütme bölümünde toplar. Son `HashAggregate` rota toplamlarını üretir. Genel ilk 10 sorgusunda `TakeOrderedAndProject` hata sayısı ve rota ile sıralayıp sınırlar. [Spark planı](../kanit/explain-toplu-3m.txt)

**Performans kararı: IP tablosuyla broadcast join.** IP tablosu küçük, log tablosu büyüktür. H5’teki map tarafı (broadcast) join küçük tabloyu her göreve kopyalar, büyük tarafı ağda taşımaz; broadcast kapatılınca Spark iki tarafı da IP’ye göre shuffle edip sıralar (SortMergeJoin, reduce tarafı join). Kararı `is/toplu_karar_deneyi.py` ile aynı 2.988.220 temiz satırda üç koşulda ölçtük: mevcut kod (broadcast, 8 shuffle bölümü), broadcast kapalı, ve Spark’ın varsayılanı olan 200 shuffle bölümü (kit bunu 8’e indirir). Her koşul bir ısınma ve beş tur çalıştı, turların sırası döndürüldü; üç koşul da aynı sonucu verdi. Shuffle yazma miktarı Spark UI’nin REST arayüzünden alındı.

**Tablo 6.** Kurum türü × rota başına istek ve 5xx sayımında join stratejisi ve shuffle bölüm sayısı.

| Koşul | Plandaki join | Ortalama (ms) | Ortanca (ms) | Shuffle yazma (MB) |
|---|---|---:|---:|---:|
| Broadcast, 8 bölüm (mevcut) | `BroadcastHashJoin` | 1.356,3 | 1.239,4 | 0,09 |
| Broadcast kapalı, 8 bölüm | `SortMergeJoin` | 2.870,0 | 2.666,6 | 32,73 |
| Broadcast, 200 bölüm | `BroadcastHashJoin` | 1.721,7 | 1.450,3 | 0,17 |

Broadcast, sort-merge’e göre ortalama süreyi 2,1 kat kısalttı (2.870,0 ms → 1.356,3 ms); shuffle yazması 32,73 MB → 0,09 MB. Büyük taraf ağda taşınmadı, H5’teki gibi yalnız küçük tablo kopyalandı. 200 shuffle bölümü 8’e göre 1,3 kat yavaştı: her bölüm ayrı bir görev açar ve bu veri boyutunda görev başlatma maliyeti işin kendisini aşar (kitin 8’e indirme gerekçesi). Kodda broadcast join ve 8 shuffle bölümü kalıyor. [Karar deneyi, süreler ve üç plan](../kanit/explain-karar-deneyi.txt) · [Deney kodu](../is/toplu_karar_deneyi.py)

![Spark UI aşamalar listesi](../kanit/spark-ui-asamalar.png)

**Şekil 2.** Karar deneyi çalışırken Spark UI aşamaları.

![Spark UI görev süresi dağılımı](../kanit/spark-ui-gorev-dagilimi.png)

**Şekil 3.** En çok görevli aşamanın görev süresi dağılımı (Summary Metrics). Görüntüdeki aşama ham JSON’u okuyup temizleyen ilk aşamadır: gün başına bir dosya olduğu için 14 görev vardır ve her görevin girdisi aynıdır (36,8 MiB, yaklaşık 214 bin kayıt). Görev süreleri 5 s ile 15 s arasında, ortanca 15 s. Girdiler eşit olduğu için bu fark veri çarpıklığı değildir: 14 görev 10 çekirdeği paylaşınca ilk dalgadaki görevler kaynak yarışıyla yavaşlamış, çöp toplama süresi de 93 ms’den 0,5 s’ye çıkmış. Çarpık bir anahtarda ise tek bir görevin girdisi ötekilerden büyük olurdu. Yüksel’in 10.000 satırlık pilotunda her aşama tek görevle çalıştığı için bu dağılım görülemiyordu. [Pilot ekran görüntüleri](../kanit/yuksel/)

## 8. Akış hattı (Z8)

**Konu tasarımı.** Her deney kendi konusunu (`web-loglari-<deney>`) 8 bölüm ve IP–yol anahtarıyla açar (Bölüm 6). Bölüm sayısı, tüketim paralelliğinin üst sınırıdır: bir bölümü aynı anda en fazla bir Spark görevi okur. Bu yüzden sayıyı senaryo kartındaki tepe hızı ile bir bölümün ölçülen tüketim hızından hesapladık. Tek bölümlü konuya önceden biriktirilen 150.326 olayı akışın temizleme sorgusu (doğrulama, tekilleştirme, Delta yazımı) ilk (ısınma) ve son (kısmi) yığın hariç tam mikro-yığınlarda ortalama **1.690 olay/s** ile eritti; aynı birikim 8 bölümde 3.112 olay/s ile, yani 1,8 kat hızla eridi (yerel Spark 10 çekirdek). Gereken bölüm sayısı ⌈12.000 ÷ 1.690⌉ = **8**; çökmeden sonra birikimi eritebilmek için %50 payla 11. Her bölüm ayrı bir yürütücüde bu hızla işlenirse 8 bölüm tepe hızını karşılar ama %50 payı bırakmaz; üretimde konuyu 11 bölümle açarız. Bu hesap bölümlerin ayrı makinelerde işlendiğini varsayar. Aynı bilgisayarda 8 bölüm, tek bölümün 1,8 katı hız verdi, 8 katı değil: görevler aynı 10 çekirdeği ve yaklaşık 1 GB’lık Spark belleğini paylaşıyor (günlüklerde bellek uyarıları var). Sıra garantisi yalnız bölüm içinde geçerlidir: aynı IP–yol çiftinin olayları aynı bölüme düştüğü için kendi aralarında sıralıdır; bölümler arasında ve Spark çıktısında sıra yoktur. Pencereler bu yüzden geliş sırasına değil olay zamanına göre kurulur. Bölüm sayısı sonradan artırılabilir, ama anahtarın bölüm eşlemesi değişir ve aynı anahtarın eski ve yeni olayları farklı bölümlere düşer (H3 §3.4); bu yüzden baştan paylı seçilir. [Tüketim hızı ölçümü](../kanit/bolum-kapasitesi/) · [Ölçüm kodu](../is/deney_tuketim_hizi.py)

**Üretici ayarları.** `acks=all` ile üretici her mesaj için eşzamanlı bütün kopyaların (ISR) onayını bekler; lider broker yazdıktan hemen sonra çökse bile onaylanmış mesaj kaybolmaz. Bedeli, her gönderimin en yavaş kopyanın onayı kadar gecikmesidir. İdempotent üretici her mesaja üretici kimliği ve sıra numarası ekler; ağ hatasından sonra yeniden denenen gönderimi broker ikinci kez yazmaz. Bedeli küçük bir başlık ve bağlantı başına uçuştaki istek sayısının beşle sınırlanmasıdır. Kayıp sınırımız %1 olduğu ve 30 saniyelik uyarı hedefinin yanında birkaç milisaniyelik onay gecikmesi önemsiz kaldığı için iki ayarı da açık tuttuk. İdempotentlik uygulamanın bilerek ikinci kez gönderdiği olayı ayıklamaz; onu Spark’taki `olay_id` tekilleştirmesi ayıklar.

**Sorgular, pencere ve eşik.** İki Spark sorgusu kullanılır. İlk sorgu Kafka içeriğini doğrular, 10 dakika watermark ile tekrarları ayırır, temiz Delta’ya yazar ve isteğe bağlı Elasticsearch çıkışı verir. İkinci sorgu temiz Delta’dan olay zamanına göre 20 saniyelik sabit pencerelerde toplam 5xx oranını (akış sorusu 1) ve rota başına ortalama `sure_ms` değerini (akış sorusu 2) üretir. Pencere sabittir (tumbling): her olay tek pencereye girer, oran iki kez sayılmaz. Uyarı `update` kipinde her tetikte güncellendiği için uyarı gecikmesini pencere boyu değil tetik aralığı ve işleme süresi belirler (ölçülen 21,863 s). 20 saniye, ortalama hızda pencere başına yaklaşık 30.000 isteğe dayanan kararlı bir oran verir; daha kısa pencere düşük trafikte oranı birkaç olaya dayandırıp yanlış alarm üretir. Tetik aralığı beş saniye, 5xx uyarı eşiği %10’dur. Eşik, 14 günlük toplu veride en çok hata üreten 10 rotanın 5xx oranlarının %6,34–%6,46 aralığında kalmasına göre seçildi: %10 olağan hata düzeyinin üstünde ama ani bir hata patlamasını kaçırmayacak kadar düşüktür. `update` kipi ilk sonucu watermark’ın dolmasını beklemeden gösterir ve geç olayla güncelleyebilir. Rapor, her pencere ve rota için en büyük mikro-yığın kimliğinin sonucunu kullanır. [Rota sonuçları](../kanit/toplu-3m/rota-5xx.csv) · [Akış kodu](../is/akis_iskelet.py) · [Spark Structured Streaming 3.5 serisi](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html)

**Watermark deneyi.** Yönergedeki deneyi aynı sürede (300 s, 50 olay/s, 8 bölüm) üç kez koştuk: senaryo kartının oranıyla (%1), `--gec-orani 0.3` ile, ve kısa watermark’ın bedelini görmek için `--gec-orani 0.3` ile 1 dakikalık watermark’la. Üretici gönderirken akış çalıştı; üretici bitince akış durduruldu, `--bekleyeni-isle` bekleyen veriyi işledi. Sonra `is/deney_kafka_sayim.py` konudaki bütün mesajları akışla aynı doğrulamadan geçirip temiz Delta tablosuyla olay olay karşılaştırdı. Üreticinin geç olayları 30 saniye ile 10 dakika arasında geriye tarihlidir.

**Tablo 7.** Watermark deneyi: üç koşunun sayımları.

| Ölçüt | Kart oranı, 10 dk | %30 geç, 10 dk | %30 geç, 1 dk |
|---|---:|---:|---:|
| Üreticinin “gönderilen” sayısı | 15.000 | 15.000 | 15.000 |
| Kafka mesajı | 15.042 | 15.036 | 15.034 |
| Bilerek gönderilen birebir tekrar | 42 | 36 | 34 |
| Doğrulamadan geçmeyen olay | 9 | 12 | 13 |
| Sayılması gereken tekil olay | 14.991 | 14.988 | 14.987 |
| …bunların geç olanı (≥ 30 s) | 158 | 4.401 | 4.443 |
| Temiz Delta’ya giren tekil olay | 14.991 | 14.988 | 11.080 |
| **Sayıma girmeyen (watermark dışı)** | **0 (%0)** | **0 (%0)** | **3.907 (%26,07)** |
| Pencerelerdeki toplam istek | 14.991 | 14.988 | 11.074 |

Kafka’daki mesaj sayısı “gönderilen”den büyüktür: üretici bazı olayları bilerek iki kez gönderir ama bunları “gönderilen”e katmaz. Tekilleştirme olmasaydı çıktı gönderilenden fazla çıkardı; bizde temiz tablo bu kopyaları ayıklar. “Gönderilen” ile “sayılması gereken” arasındaki fark, eksik ya da `null` alan yüzünden doğrulamadan geçmeyen olaylardır; bunlar watermark kaybı sayılmaz. Kart oranında 10 dakikalık watermark hiçbir olayı atmadı. Kayıp sınırı (%1) karşılandı. %30 geç veride de 10 dakikalık watermark hiçbir olayı atmadı. Üreticinin geç olayları en fazla 10 dakika geç geldiği için hepsi watermark içinde kaldı. Aynı %30 geç veride 1 dakikalık watermark 3.907 olayı (%26,07) attı. Kaybolanların hepsi 60 saniyeden geç gelmişti; kısa watermark pencereyi yaklaşık 9 dakika erken kesinleştirir ama kayıp, kartın izin verdiği %1’in 26,1 katıdır. Pencere toplamı ile temiz tablo arasındaki fark: kart 0, gec30 0, gec30w1 6; fark, ikinci sorgunun watermark’ının da geç olay atmasından gelir. [Deney tablosu](../kanit/watermark-deneyi.csv) · [Koşu günlükleri ve sayımlar](../kanit/watermark/) · [Sayım kodu](../is/deney_kafka_sayim.py)

**Hangisinden ödün verdik?** Senaryo kartında geç olayların gecikmesi en fazla 10 dakika, kayıp sınırı %1, uyarı süresi 30 saniyedir. Uzun watermark kaybı azaltır ama pencerenin kesinleşmesini geciktirir. Watermark’ı 10 dakika seçerek kart koşullarındaki geç olayların hiçbirini atmamayı hedefledik; ölçümde kart oranında kayıp %0, %30 geç veride %0 oldu; 1 dakikalık watermark aynı veride %26,07 kaybettirdi. Bedeli durum (state) büyüklüğü ve pencerenin kesinleşmesinin 10 dakika gecikmesidir. 30 saniye hedefini `update` kipiyle koruyoruz: uyarı pencere kesinleşmeden ilk yığında çıkar, geç olaylarla güncellenebilir. Yani kesinlikten değil, durum maliyetinden ve uyarının sonradan düzeltilebilmesinden ödün verdik.

**Yeniden başlatma deneyi.** Akışı `--cikti s3` ile başlattık. Üretici 180 saniye boyunca gönderirken 60. saniyede Spark sürecini `SIGKILL` ile öldürdük; o an Kafka’da 3.206 mesaj vardı. 15 saniye sonra akışı aynı deney adı ve checkpoint’le yeniden başlattık. Üretici bitince bekleyen veriyi işleyip konudaki bütün mesajları temiz tabloyla karşılaştırdık: sayılması gereken 8.996 olaydan 8.996 tanesi temiz tablodaydı, kaybolan olay 0, temiz tabloda iki kez yazılan `olay_id` 0, pencerelerdeki toplam 8.996 oldu. Çökme hiçbir olayı kaybettirmedi, hiçbir olayı iki kez yazdırmadı. Spark checkpoint’ten devam eder. Bir yığın tekrar yürütülürse Delta’nın işlem kimlikleri aynı yığının yeniden commit edilmesini önler. [Deney kaydı](../kanit/yeniden-baslatma.csv) · [Günlükler ve sayım](../kanit/yeniden-baslatma/)

Koray’ın daha önceki 220 olaylık kontrollü pilotu aynı davranışı küçük ölçekte göstermişti: 101 Kafka satırından 100 olay sayıldı, yeni veri olmadan yeniden başlatma sayımı değiştirmedi, %50 geçlik evresinde watermark dışındaki 10 olay sayıma girmedi. [Yerel akış pilotu](../kanit/akis-pilot.txt) · [Dört evrenin ölçümü](../kanit/akis-pilot.csv)

Spark aynı checkpoint’le ofsetleri ve durumu geri alır. `foreachBatch` tekrar yürüyebilir. Delta `txnAppId` ve `txnVersion` ile aynı yığını ikinci kez commit etmez. Elasticsearch’te aynı `_id` yazılınca belge üzerine yazılır. Delta, ES ve konsol arasında tek bir atomik commit bulunmadığından kısmi başarı mümkündür. Konsol uyarısının yeniden yazılması mümkündür. Yeniden çalıştırırken mevcut checkpoint korunur. Yeni bağımsız çalışma için yeni deney adı ve konu seçilir. [Delta işlem kimliği](https://docs.delta.io/delta-streaming/) · [Akış kodu](../is/akis_iskelet.py)

**Teslim garantisi, hedef bazında.** Checkpoint tek başına en az bir kez sağlar. Bunun üstüne Delta’da `txnAppId`/`txnVersion` ile idempotent commit ve watermark içinde `olay_id` tekilleştirmesi eklendiği için temiz Delta tablosu ve pencere sayımları **tam bir kez** davranır; üreticinin bilerek gönderdiği kopyalar da ayıklanır. Yeniden başlatma deneyi bunu ölçümle gösterir: çökme ve yeniden başlatmada kaybolan da iki kez yazılan da olay olmadı. Bu garanti watermark süresiyle sınırlıdır: 10 dakikadan geç gelen kopya ayıklanamaz, geç olay da sayıma girmez. Elasticsearch’e yazım **en az bir kez** gerçekleşir, kararlı `_id` sayesinde tekrar sonucu değiştirmez. Konsol uyarısı **en az bir kez**dir; aynı pencere için birden fazla satır çıkabilir.

## 9. Servis deposu ve arama (Z6, Z9)

**Erişim deseni.** Servis deposunu sonuçlarımızı kimin, ne sıklıkla ve hangi sürede sorgulayacağına göre seçtik. Sıklıklar bir e-ticaret sitesinin işletimi için yaptığımız tasarım varsayımıdır; gecikme sınırı senaryo kartından, ölçülen p99 yerel kitten gelir.

**Tablo 8.** Erişim desenleri.

| Erişim | Kim | Sorgu | Sıklık (varsayım) | Sınır | Ölçülen p99 |
|---|---|---|---|---|---:|
| Son 5xx olayları | Uyarıyı alan nöbetçi mühendis | `durum` 500–599, `olay_zamani` azalan, ilk 5 | Uyarı başına birkaç kez; yoğun saatte dakikada birkaç | p99 ≤ 2.000 ms | 8,082 ms |
| 5xx’in rotalara dağılımı | Pano, otomatik yenileme | Aynı filtre, `yol` kovaları | 30 saniyede bir (uyarı hedefiyle aynı ritim) | p99 ≤ 2.000 ms | 15,653 ms |
| Saatlik trafik, rota başına 5xx | Analist, haftalık rapor | Delta üzerinde Spark | Günde birkaç kez | Dakikalar | toplu iş 2,6 dk |

İlk iki erişim sık, düşük gecikmeli, süzme + toplama biçimindedir ve yazımı akıştan sürekli gelir; bu desen ters indeks ve sütun değerleri üzerinde toplama yapan bir arama motoruna uyar. Üçüncüsü seyrek ve gecikmeye toleranslıdır; servis deposuna kopyalanmaz, Delta’da kalır. **Veri modeli:** her log olayı tek bir belgedir (gömme; başka belgeye referans yok, çünkü sorgular tek olay üzerinde çalışır ve birleştirme gerektirmez). Elasticsearch’te sorgu deseni HTTP durum aralığı, zaman ve rota üzerinde filtre veya toplama. Her olay bir belge olur. `olay_zamani` türü `date`, `yontem` ve `yol` türü `keyword`, `durum` türü `integer`, `sure_ms` türü `double`. `dynamic: strict` şemayı sabitler. Kelime analizi kullanılmaz çünkü örnek arama ve toplama rota tam değeriyle çalışır. Belge anahtarı ham JSON’dan türetilen SHA-256’dır. Tek shard yerel deney için yeterliydi. Üretimde zaman bazlı indeksler, replika ve shard yükü ölçümü gerekir.

**Shard anahtarı ve monoton anahtar riski.** Elasticsearch belgeyi `_id` değerinin hash’iyle shard’a yönlendirir. `_id` olarak SHA-256 kullandığımız için birden çok shard’a geçildiğinde yazımlar düzgün dağılır, sıcak shard oluşmaz. Anahtar olarak `olay_zamani` ile aralık bölümlemesi seçseydik H3’teki aralık yönteminin riskine düşerdik: zaman monoton artar, bu yüzden bütün yeni yazımlar en son aralığın shard’ına gider ve tepe saatte 12.000 olay/s tek düğüme yüklenir. Aynı risk 10× planındaki zaman bazlı indekslerde de vardır: yazımın tamamı güncel indekse gider. Bu yüzden güncel indeksin birincil shard sayısı yazma hızına göre, eski indekslerinki sorgu yüküne göre ayarlanmalıdır.

**Neden Elasticsearch, MongoDB değil?** İki soru da metin alanında süzme ve kova toplaması gerektiriyor; şablon arama katmanını Elasticsearch ile tanımlıyor. MongoDB belge deposu olarak bu sorguları da çalıştırabilirdi ve H3’e göre normalde tutarlılığı seçer (PA/EC). Bizim servis sorgularımız ise tutarlılıktan çok düşük gecikme istiyor; Elasticsearch’ün ters indeksi ve toplama motoru bu iş için daha uygun. [Eşleme ve yazıcı](../is/akis_iskelet.py)

Örnek 5xx araması 293 eşleşme döndürdü. Aynı durum filtresiyle yol toplamasında `/sepet` 21 belgeyle kaydedilen ilk kovaydı. Bu sonuç Şekil 5’teki toplu sıralamayla çelişmez: Elasticsearch tam `yol` değeriyle (`/urun/214`, `/urun/215` …) topladığı için ürün sayfalarının hataları ayrı kovalara bölünür, toplu iş ise bunları `/urun/{id}` rotasında birleştirir. Ayrıca indeks akış demosunun 293 hatalı olayını, Şekil 5 toplu hattın 14 günlük verisini içerir. P99 için sorgu türü başına 100 süre alındı. Yakın sıra yöntemiyle (`ceil(0,99 × n)`) arama p99’u 8,082 ms, toplama p99’u 15,653 ms oldu. Bu yerel örnekte 2.000 ms sınırını karşıladılar. Üretim eşzamanlılığı ve indeks büyüklüğü için ayrı ölçüm gerekir. [Arama yanıtı](../kanit/es-arama.json) · [Toplama yanıtı](../kanit/es-toplama.json) · [Ham gecikmeler](../kanit/es-p99.csv)

İki isteğin değiştirdiği alanlar aşağıda. Her ikisi `web-loglari-arama/_search` yoluna gönderilir ve `durum` alanını 500–599 aralığına süzer. Arama son beş olayı döndürür. Toplama aynı olaylardan en çok görülen beş yolu getirir. [Tam sorgular](../README.md#2-akışı-çalıştır)

```json
{"size": 5, "sort": [{"olay_zamani": "desc"}]}
{"size": 0, "aggs": {"yollar": {"terms": {"field": "yol", "size": 5}}}}
```

## 10. Veri kalitesi ve bulgular (Z10)

### KVKK ve veri minimizasyonu

Bu projede grup üreticisi sentetik `10.x.x.x` IP adresleri ve örnek kullanıcı ajanları üretti. Gerçek web logunda IP, zaman, kullanıcı ajanı ve URL birlikte kişiyi belirlemeye elverişli olabilir. Yerel ham S3 ve Kafka yükünde IP ve ajan bulunur. Toplu iş ham IP’yi boyut birleştirmesinde kullanır ve işlenmiş Parquet/Delta’ya IP veya ajan yazmaz. Akış da bu alanları temiz Delta ve Elasticsearch belgelerine almaz. Elasticsearch’te tam `yol` vardır. Hash kimliği ve alan çıkarmak tek başına hukuki anlamda anonimleştirme sağlamaz. [Üretici](../araclar/uretici.py) · [Toplu iş](../is/toplu_log.py) · [Akış](../is/akis_iskelet.py)

Gerçek veri için geçerli işleme şartı ve amaç belirlenir. Analitiğin gerektirmediği IP ve ajan türetilmiş sonuçlardan çıkarılır. Toplama katmanında URL sorgu dizeleri ve tanımlayıcı yol parçaları temizlenir. Ham dosyaların ve yedeklerinin erişimi sınırlandırılır, aktarım ve saklama şifrelenir. Senaryodaki 30 günlük ham saklamaya uygun S3 yaşam döngüsü, Kafka saklama ve varsa indeks silme süreleri ayrıca yapılandırılır. Demo bu süreleri otomatik olarak uygulamaz. Kanunun 4, 7 ve 12. maddeleri amaçla sınırlılık, gereksiz veri imhası ve güvenlik tedbirleri için esas alındı. [6698 sayılı Kanun](https://www.kvkk.gov.tr/Icerik/6649/Personal-Data-Protection-Law) · [İmha yönetmeliği](https://www.kvkk.gov.tr/Icerik/5441/KISISEL-VERILERIN-SILINMESI-YOK-EDILMESI-VEYA-ANONIM-HALE-GETIRILMESI-HAKKINDA-YONETMELIK)

### Ham veri kusurları ve temizlik

Kirli veriyi yönergedeki büyüklükte, `--toplu 3000000 --gun 14` ile üretilen ham veride saydık. `analiz/kalite_s3.py` S3’teki JSONL satırlarına doğrudan bakarak eksik anahtarı açık `null` değerden ayırdı; Spark şema uygulandıktan sonra ikisini de geçersiz saydı. Kurallar Yüksel’in 10.000 satırlık ilk pilotundakiyle aynıdır. [Kalite dökümü](../kanit/toplu-3m/veri-kalitesi.csv) · [Spark çıktısı](../kanit/explain-toplu-3m.txt) · [Sayım kodu](../analiz/kalite_s3.py)

**Tablo 9.** 14 günlük ham verinin kalite sayımı.

| Kontrol | Kayıt | Uygulanan karar |
|---|---:|---|
| Ham giriş | 3.000.000 satır | JSON şeması ile oku. |
| Birebir tekrar | 5.769 satır | Bir örneği tut. |
| Eksik anahtar | 3.063 satır | Dışarıda bırak. |
| Açık `null` | 2.955 satır | Dışarıda bırak. |
| Boş metin | 0 satır | Olduğunda dışarıda bırak. |
| Tekilleştirme sonrası geçersiz | 6.011 satır | Analiz paydasına katma. |
| Temiz, IP join öncesi ve sonrası | Her birinde 2.988.220 satır | Parquet ve Delta’ya yaz. |

**Kirli veri kararı.** Kusurlu kayıtları düzeltmiyor, atıyoruz: eksik `durum` ya da `sure_ms` için doğru değeri tahmin edecek bilgi yok, varsayılan bir değer yazmak ise hata oranını ve ortalama süreyi bozar. Kusurlu kayıtların ham veri içindeki payı %0,20. Her koşu atılan satır sayısını yazdırır. Ham dosya depoda kaldığı sürece bu kayıtlar tekrar incelenebilir. Senaryodaki 30 günlük saklama hedefi için üretimde ayrıca yaşam döngüsü kuralı gerekir. Tekrarlar ise tek örneğe indirilir, çünkü aynı isteği iki kez saymak trafiği ve hata sayısını şişirir.

![Türkiye saatine göre trafik](../kanit/toplu-3m/saatlik-trafik.png)

**Şekil 4.** 14 günde Türkiye saatine göre istek sayısı. En yoğun saat 22.00–22.59 (238.843 istek), en sakin saat 05.00–05.59 (18.319 istek); zirve en sakin saatin 13,0 katıdır. [Spark saatlik sonuç](../kanit/toplu-3m/saatlik-trafik.csv)

![Rota başına HTTP 5xx sayısı](../kanit/toplu-3m/rota-5xx.png)

**Şekil 5.** 5xx adedine göre ilk 10 rota. `/urun/{id}` 1.149.195 istekte 73.498 hatayla adette ilk sıradadır; rotanın temiz trafikteki payı %38,5, hata oranı %6,40. Hata oranı ise ilk 10 rotada %6,34–%6,46 ile neredeyse aynıdır (fark 0,12 puan): hata adedini rotanın kendisi değil aldığı trafik belirliyor, belirli bir rota arızalı görünmüyor. [Spark rota sonucu](../kanit/toplu-3m/rota-5xx.csv)

<!-- sayfa -->

## 11. Bu sistem nerede kırılır? (Z11)

**Tablo 10.** Dört kırılma noktası, gözlem ve müdahale.

| Nokta | Tetikleyen | Belirti ve kanıt | Üretim müdahalesi |
|---|---|---|---|
| Toplu Parquet üzerine yazımı | Yayımlanmış hedef üzerine dosyalar yazılırken Spark kesilir. | Yüksel’in canlı koşusunda `UNABLE_TO_INFER_SCHEMA`. Aynı işte Delta sürüm 0 ve 1.000 satır okunabildi. | Delta commit’iyle yayımla. Sıradan Parquet için yeni hedefe yaz, doğrulanmış manifest ile okuyucuyu geçir. |
| Akış uyarısı birikmesi | Spark yığın süresi tetik aralığını aşar veya giriş Kafka okuma bütçesini geçer. | Koray’ın koşusunda Spark 5.000 ms yerine 9.826 ve 11.749 ms yığın süreleri yazdı. Uyarı 21,863 s’de çıktı. Üretici hedefi 2.000 olay/s olan canlı deneyde 32 yığın tetik aralığını aştı, en uzunu 16,1 s sürdü (Deney 4). | Kafka gecikmesi ve en eski bekleyen olay yaşını izle. Durum maliyetini ve ES bulk yazımını ölç. Tüketim paralelliği ve yığın sınırını yük testine göre ayarla. |
| Akış işinin çökmesi | Spark süreci yarıda ölür (bellek, makine, elle `kill`). | Yeniden başlatmada 0 olay kayboldu, 0 olay iki kez yazıldı (Deney 5). | Checkpoint’i dayanıklı depoda tut, işi otomatik yeniden başlat; her hedefe idempotent yaz. |
| Tek Kafka broker ve tek kopya | Tek broker kapanır, erişimi kesilir veya diski kaybedilir. | Geçici broker durunca bölüm metadata isteği `_TRANSPORT` verdi. Disk korunarak yeniden açıldığında uç ofset toplamı 221 olarak okundu. | Üç broker ve kopya, `min.insync.replicas=2`, arızaya dayanıklı denetleyici düzeni, ayrı hata alanları. |

### Deney 1. Yazarken kesinti

Yüksel 18 Kasım 2026’da Windows/Compose üzerinde 3.010.000 ham satır içeren kaynaktan, ayrı deney hedeflerine üzerine yazma başlattı. Başlangıçtaki her hedef 1.000 satır taşıyordu. Her biçim için Spark görevi başladıktan sonra `Ctrl+C` uygulandı. Yeniden okuma Delta sürüm 0 ve 1.000 satır verdi. Parquet okuyucu `UNABLE_TO_INFER_SCHEMA` verdi. Bu hata okuyucunun o hedefte şema çıkaramadığını gösterir. Dizin içindeki geçici nesneler bu deneyde sayılmadı. [Komutlar ve çıktı](../kanit/yuksel/delta-parquet-canli-kesinti.txt)

İkinci kontrollü denemede Spark görevi istisnaya zorlandı. Delta sürüm 0’da 9.959 satır kaldı. İki deneyde de Delta’nın son commit’i erişilebilir kaldı. Aynı diskin veya SeaweedFS düğümünün kaybı bu kapsamın dışında. Kurtarma planı, nesne deposu tekrar erişilebilir olunca son commit’i ve satır sayısını doğrular. [Kasıtlı görev hatası](../kanit/yuksel/delta-atomik-yazma.txt)

<!-- sayfa -->

### Deney 2. Mikro-yığın gecikmesi ve uyarı süresi

Koray 50 adet sentetik `503` kaydının Kafka tarafından onaylandığı zamanı `1794931398.061 s` Unix epoch, konsolun `50/50` uyarısı yazdığı zamanı `1794931419.924 s` olarak kaydetti. Fark 21,863 saniyedir. Bu ölçüm Kafka onayını başlangıç alır ve Spark konsolunda biter. Kafka’ya ulaşmadan önce geçen kaynak süresi ve bir bildirim kanalına iletim süresi ölçülmedi. Tek koşuda hedefe 8,137 saniye pay kaldı. [Gönderim zamanı](../kanit/uyari-gonderim.txt) · [Spark zaman damgaları](../kanit/uyari-akis.log)

Spark’ın 9.826 ve 11.749 ms yığın süreleri 5.000 ms tetik aralığını aştı. Bu, iki arka arkaya işleme katmanı ve tek bilgisayar üzerindeki kaynak paylaşımı nedeniyle izlenmesi gereken bir belirtidir. Tepe yükü deneyinde giriş sayısı, Spark giriş/işleme hızı, Kafka bölüm gecikmesi ve pencereden uyarıya geçen süre birlikte kaydedilir. Yararlı karşılaştırma için koşu başlangıcındaki Docker profili, bölüm sayısı, checkpoint, veri hacmi ve su işareti kayda alınır. [Ortak kırılma kaydı](../kanit/kirilma-deneyi.txt)

### Deney 3. Tek Kafka broker kesintisi

Koray’ın çalışma alanında yerel akış pilotunun tek brokerı durduruldu. Kafka istemcisi sekiz bölümün metadata bilgisine erişirken `_TRANSPORT` hatası aldı. Yeniden başlatmanın ilk yoklaması da başarısız oldu. Sonraki açılışta brokerın hazır sinyalini bekledik. Sekiz bölümden okunan uç ofsetlerin toplamı kesinti öncesindeki 221 değerine eşitti. Bu deney süreç kesintisini ve korunmuş diskle yeniden açılışı kapsar. [Broker kesintisi kaydı](../kanit/kirilma-deneyi.txt)

### Deney 4. Tepe yük ve tüketim kapasitesi

Yönergenin önerdiği gibi yükü tepeye çıkardık. Akış 8 bölümlü konuda çalışırken üreticiyi 2.000 olay/s hedefi ve 120 turla başlattık. Üretici toplam 240.000 olay kaydetti. Ayrıca 1 ve 8 bölümlü konulara önceden biriktirilen olayların ne hızla eridiğini ölçtük (Bölüm 8).

- **Ne gördük?** Üretici 2.000 olay/s olarak ayarlandığında Spark, 5 saniyelik tetik aralığını aşan 32 mikro-yığın uyarısı yazdı. En uzun mikro-yığın 16,1 saniye sürdü. Bu koşuda uçtan uca uyarı gecikmesi ölçülmedi. Üretici bitince bekleyen veri işlendi ve temiz tabloya 239.809 olay girdi. Birikim deneyinde tek bölüm 1.690, sekiz bölüm 3.112 olay/s işledi (1,8 kat). Ölçülen yerel tüketim hızı, senaryonun 12.000 olay/s tepe hızının altında kaldı.
- **Neye bakarak:** Spark günlüğündeki “Current batch is falling behind” uyarıları ve yığın süreleri; birikim deneyinde Spark’ın ilerleme raporundaki mikro-yığın başına girdi satırı ve süre.
- **Gerçek sistemde:** Kafka tüketici gecikmesini (consumer lag) ve en eski bekleyen olayın yaşını izler, gecikme 30 saniyelik hedefi tehdit edince yürütücü sayısını bölüm sayısına kadar artırırdık. Bölüm sayısını Bölüm 8’deki hesapla 11 seçerdik.

[Tepe yük ve birikim kayıtları](../kanit/bolum-kapasitesi/)

### Deney 5. Akış işinin çökmesi

Bölüm 8’deki yeniden başlatma deneyidir: Spark süreci üretici gönderirken `SIGKILL` ile öldürüldü ve aynı checkpoint’le yeniden başlatıldı.

- **Ne gördük?** Çökme ve yeniden başlatma sonrasında 8.996 geçerli olayın tamamı temiz tabloda ve pencere toplamındaydı. Kayıp ve tekrar sayısı sıfırdı. Spark checkpoint’ten devam eder. Bir yığın tekrar yürütülürse Delta’nın `txnAppId` ve `txnVersion` seçenekleri aynı yığının yeniden commit edilmesini önler.
- **Neye bakarak:** Kafka’daki bütün mesajları akışla aynı doğrulamadan geçirip temiz Delta’daki `olay_id`’lerle karşılaştıran sayım (`is/deney_kafka_sayim.py`); temiz tablodaki satır ve tekil kimlik sayısı.
- **Gerçek sistemde:** İşi bir orkestratörle (ör. Kubernetes ya da YARN) otomatik yeniden başlatır, checkpoint’i çoğaltılmış nesne deposunda tutardık. Delta dışındaki hedeflere de olay kimliğiyle idempotent yazardık.

[Deney kaydı](../kanit/yeniden-baslatma.csv) · [Günlükler](../kanit/yeniden-baslatma/)

### Arıza anında neye bakarız?

1. Uyarı gecikiyorsa son başarılı mikro-yığın ve bölüm ofsetleri kontrol edilir. Birikim artarken batch süresi ve Elasticsearch bulk hataları birlikte gözlenir.
2. S3 erişilebilir fakat Parquet hedefi okunamıyorsa canlı okuyucu önceki yayımlanmış sürüme döndürülür. Delta kullanılıyorsa son commit ve satır sayısı denetlenir.
3. Kafka’ya erişim yoksa broker ve ISR durumu incelenir. `failOnDataLoss=true` hatası varsa gereken ofsetin hâlâ saklandığı doğrulanır. Akışın mevcut deney kimliği ile checkpoint’i korunur.

## 12. Yapay zekâ kullanım beyanı (Z12)

Yapay zekâ araçlarını kod, deney betiği ve rapor metni için kullandık. Rapordaki ölçüm sayılarını araçlar yazmadı; `kanit/` altındaki betik çıktılarından ve ekran görüntülerinden geldiler ve her biri `kanit/olcumler.csv`’de kaynağıyla durur.

**Tablo 11.** Hangi araç, hangi adımda, ne kadarı.

| Araç | Adım | Ne üretti | Ne kadarı |
|---|---|---|---|
| ChatGPT | Başlangıç; Yüksel’in toplu hattı (Adım 6, 8, 10) | PySpark toplu işi ile biçim, Delta ve kesinti deney betikleri | İlk taslaklar (Yüksel’in beyanı); son hâlleri Yüksel düzenledi |
| Codex | Koray’ın bütünleştirme çalışması (Adım 4, 7, 11, 15–16) | Z1 hesabı, yerel pilot üretimi ve ölçüm dışa aktarma kodu, grafikler, ortak ölçüm CSV’si, mimari şema, README, ilk bütünleşik rapor ve sunum taslakları | Bu dosyaların taslağının tamamı. Codex sabit tarihli toplu pilotu ve 220 olaylık akış pilotunu Koray’ın bilgisayarında çalıştırdı |
| Claude (Anthropic) | İnceleme ve tamamlama, 27 Kasım–4 Aralık | Raporun yönergeye göre incelenmesi. Rapor metninde Özet’teki soru tablosu, Bölüm 4’teki H1 eşik kararı, Bölüm 5’teki nesne deposu bedeli, Bölüm 6’daki PACELC tablosu, Bölüm 8’deki konu tasarımı, üretici ayarları, deney anlatımları ve teslim garantisi, Bölüm 9’daki erişim deseni ve shard metinleri, Bölüm 11’deki Deney 4–5. Kodda `deneyler/` klasörü, `is/deney_kafka_sayim.py`, `is/deney_tuketim_hizi.py`, `is/toplu_karar_deneyi.py`, `analiz/kalite_s3.py`. 4 Aralık’ta: `is/toplu_bicim_olcumu.py` ve `is/toplu_performans_deneyi.py`’de tekrar ölçümün okuma aşamasını atlamasına yol açan hatanın ve `deneyler/ozet.py`’de kısmi son yığının bölüm hızına katılması hatasının düzeltilmesi, biçim ve birleştirme yorumlarının koşudan koşuya oynamayı hesaba katması, Spark UI yorumu, rapordaki sayıları ölçüm tablosuyla karşılaştıran `deneyler/sayi_kontrol.py` (Adım 16.5). | Sayılan metinlerin ve dosyaların tamamı. Deney sayıları tablolara `deneyler/ozet.py` ile betik çıktılarından aktarıldı |

8 Aralık’taki son kontrolde Codex, ölçümlerle rapor ve sunum metnini karşılaştırdı. Mikro-yığın süresi, yeniden başlatma sonucu ve ham veri saklama hakkındaki ifadeleri düzeltti ve PDF üretimini geçici bir kopyada sınadı.

Mimari kararları ve gerekçelerini grup olarak savunuyoruz; teslimden önce kodu, bulguları ve bu beyanı inceleyip onaylıyoruz. [Yüksel’in taslağı](../kanit/yuksel/BSM461-Yuksel-Rapor-Bolumleri.md) · [Deney betikleri](../deneyler/OKU.md)

### Ek A. Ham veri sözlüğü

**Tablo 12.** İki hattın sentetik web logu alanları.

| Alan | Ham tür | Açıklama ve örnek |
|---|---|---|
| `olay_zamani` | ISO 8601 metin | UTC olay zamanı, `2026-11-17T15:25:56.018Z`. |
| `ip` | Metin | Sentetik istemci adresi, `10.190.254.204`. |
| `yontem` | Metin | HTTP yöntemi, `GET`. |
| `yol` | Metin | Tam istek yolu, `/urun/214`. |
| `durum` | Tamsayı | HTTP kodu, `200`. |
| `bayt` | Tamsayı | Yanıt uzunluğu, `11491` bayt. |
| `sure_ms` | Sayı | Yanıt süresi, `10,2` ms. |
| `ajan` | Metin | Kullanıcı ajanı, `Mozilla/5.0 (iPhone)`. |

Verideki dört kusurun her biri verimizde görüldü. **Çarpık anahtar:** en sık IP olayların %16,30’unu üretti (Bölüm 6). **Geç olay:** kart oranlı koşuda sayılması gereken 14.991 olaydan 158 tanesi en az 30 saniye geç geldi (Tablo 7). **Tekrar:** 14 günlük ham veride aynı JSON 5.769 kez tekrarlandı. **Kirli kayıt:** 6.018 satırda eksik, `null` ya da boş alan vardı (Tablo 9). [Sentetik örnekler](../kanit/log-ornekleri.jsonl) · [Bölümleme](../kanit/kafka-bolumleme.csv) · [Kalite dökümü](../kanit/toplu-3m/veri-kalitesi.csv)

### Ek B. Ortam kanıtı

![dogrula.sh --tam çıktısı](../kanit/ortam.png)

**Şekil 6.** `./dogrula.sh --tam` çıktısı (3.12.2026). Kafka, S3, DuckDB, Elasticsearch ve Spark → S3/Delta/Kafka denemeleri. [Metin çıktısı](../kanit/ortam.txt)

### Kaynakça

- BSM 461 Büyük Veriye Giriş Dönem Projesi Ödev Yönergesi, Bölüm 1, 3–7, 8.2 ve 10. Ders kapsamında paylaşılan `Proje-Odevi.pdf`.
- BSM 461 Hafta 1 Ders Notu, “Veri Tek Makineye Sığmadığında”, §3 Üç darboğaz ve §7 Tek makine 2026’da nereye kadar gider?
- BSM 461 Hafta 3 Ders Notu, §3 Bölümleme yöntemleri ve sıcak nokta ölçütü, §5.3 PACELC.
- BSM 461 Hafta 5 Ders Notu, §5.1–5.2 Reduce tarafı ve map tarafı (broadcast) join.
- Apache Kafka 4.0. [Tasarım](https://kafka.apache.org/40/design/design/)
- librdkafka 2.6.1. [Üretici bölümleyicisi](https://github.com/confluentinc/librdkafka/blob/v2.6.1/CONFIGURATION.md)
- Apache Spark 3.5 serisi. [Structured Streaming](https://spark.apache.org/docs/3.5.6/structured-streaming-programming-guide.html) · [Kafka bağlantısı](https://spark.apache.org/docs/3.5.6/structured-streaming-kafka-integration.html)
- Delta Lake. [Akış tablosu ve idempotent yazma](https://docs.delta.io/delta-streaming/)
- Elasticsearch 8.15. [Yakın gerçek zamanlı arama](https://www.elastic.co/guide/en/elasticsearch/reference/8.15/near-real-time.html)
- Kişisel Verileri Koruma Kurumu. [6698 sayılı Kanun](https://www.kvkk.gov.tr/Icerik/6649/Personal-Data-Protection-Law) · [İmha yönetmeliği](https://www.kvkk.gov.tr/Icerik/5441/KISISEL-VERILERIN-SILINMESI-YOK-EDILMESI-VEYA-ANONIM-HALE-GETIRILMESI-HAKKINDA-YONETMELIK)

<!-- sayfa -->

## 13. Katkı beyanı

1. **Koray Temizkan** — Kafka bölümleme karşılaştırması, Spark akış hattı, Delta ve Elasticsearch yazımı, akış pencereleri ve ilgili deneyler. Yerel bütünleştirme çalışmasını yürüttü. Bu çalışmadaki otomasyon ve belge taslakları Codex desteğiyle hazırlandı.
2. **Yüksel Çoban** — Toplu Spark hattı, IP boyutuyla birleştirme ve iki toplu sorgu. Dosya biçimi, Spark performansı, Delta zaman yolculuğu, kasıtlı hata ve canlı kesinti deneyleri ile bunların kanıtları ve rapor bölümleri. 4 Aralık’ta kendi pilotundaki, okuma aşamasını atlayan hatayla ölçülmüş süreleri ölçüm tablosunda geçersiz olarak işaretledi. Teslimden önce rapordaki sayıları ölçüm tablosuyla karşılaştırdı (Adım 16.5) ve eksik 43 satırı kaynaklarıyla tabloya ekledi.
3. **Ali Elhüseyin** — İlk iş bölümünde kendisine ayrılan Z1, Z10 ve bütünleştirme görevlerini Koray Codex desteğiyle yaptı. Son iki haftada Claude ile hazırlanan deney betiklerini (Bölüm 12) kendi bilgisayarında çalıştırdı: watermark, yeniden başlatma, bölüm kapasitesi ve tepe yük deneyleri ile 3 milyon satırlık toplu ölçümler. Ortam ve Spark UI ekran görüntülerini aldı, README ile sıfırdan çalıştırma testini yaptı, sonuçları ölçüm tablosuna ve rapora aktardı. Kurulum sırasında `analiz/grafikler.py`’de matplotlib 3.9 ile numpy 2 arasındaki uyumsuzluktan çıkan hatayı bulup düzeltti. 4 Aralık’ta Claude’un hazırladığı ölçüm düzeltmelerini depoya işledi, biçim ve dosya birleştirme ölçümlerini düzeltilmiş betiklerle yeniden aldı. Commit’leri: `21f5434`, `70801e9`, `8516a75`, `991dc63`, `7d59641`, `555ec62`.

**Grup onayı ve imzalar**

Koray Temizkan — Onaylıyorum, 8 Aralık 2026.

Yüksel Çoban  ____________________________________

Ali Elhüseyin  _________________________________
