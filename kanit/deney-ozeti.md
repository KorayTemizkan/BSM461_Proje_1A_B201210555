# Deney özeti

`python3 deneyler/ozet.py` ile üretildi. Değerler `kanit/rapor-degerleri.json` içinde.

## Rapor alanları

| Alan | Değer |
|---|---|
| `adet_ilk_rota` | `/urun/{id}` |
| `b200_med` | 1.450,3 |
| `b200_ort` | 1.721,7 |
| `b200_shuffle_mb` | 0,17 |
| `b200_strateji` | `BroadcastHashJoin` |
| `b8_med` | 1.239,4 |
| `b8_ort` | 1.356,3 |
| `b8_shuffle_mb` | 0,09 |
| `b8_strateji` | `BroadcastHashJoin` |
| `bicim_karar` | Arşiv için Zstandard’ı seçiyoruz: üç kodek içinde en küçük dosyayı o verdi (JSON boyutunun %6,1 kadarı) ve 30 günlük saklamada alan kazancı, okuma süresindeki farktan daha önemlidir. |
| `bicim_satir` | 2.988.220 |
| `bicim_yorum` | En küçük dosya: Parquet Zstandard (JSON boyutunun %6,1 kadarı). En hızlı sorgu: Parquet Snappy (64,9 ms; JSON 69,3 ms). |
| `birlesik_dosya` | 15 |
| `birlesik_once_ms` | 98,6 |
| `birlesik_ort_kb` | 2.840,5 |
| `birlesik_sonra_ms` | 108,5 |
| `birlesik_yon` | çıktı |
| `bk1_hiz` | 1.548 |
| `bk1_olay` | 150.326 |
| `bk8_hiz` | 2.467 |
| `bk_karar` | 8 bölüm tepe hızını karşılıyor ama %50 payı bırakmıyor; üretimde konuyu 12 bölümle açarız. |
| `bk_min_bolum` | 8 |
| `bk_onerilen_bolum` | 12 |
| `bk_paralellik` | 10 |
| `bk_z1_yorum` | bu sayı tek bilgisayarın 10 çekirdeğine sığar. Yani 1×’te dağıtık kurulumu hız değil, (2) ve (3)’teki çökme sonrası birikimi eritme payı ve hata toleransı ile 10× büyüme gerektirir. |
| `dip_istek` | 18.319 |
| `dip_saat_araligi` | 05.00–05.59 |
| `dosya_kat` | 8,0 |
| `gec30_gec` | 4.401 |
| `gec30_gecerli` | 14.988 |
| `gec30_gecersiz` | 12 |
| `gec30_gonderilen` | 15.000 |
| `gec30_kafka` | 15.036 |
| `gec30_kayip` | 0 |
| `gec30_kayip_yuzde` | 0 |
| `gec30_pencere` | 14.988 |
| `gec30_tekrar` | 36 |
| `gec30_temiz` | 14.988 |
| `gec30_temiz_tekrar` | 0 |
| `gec30w1_gec` | 4.443 |
| `gec30w1_gecerli` | 14.987 |
| `gec30w1_gecersiz` | 13 |
| `gec30w1_gonderilen` | 15.000 |
| `gec30w1_kafka` | 15.034 |
| `gec30w1_kayip` | 3.907 |
| `gec30w1_kayip_yuzde` | 26,07 |
| `gec30w1_pencere` | 11.074 |
| `gec30w1_tekrar` | 34 |
| `gec30w1_temiz` | 11.080 |
| `gec30w1_temiz_tekrar` | 0 |
| `gzip_mb` | 34,1 |
| `gzip_ms` | 78,0 |
| `gzip_oran` | 6,1 |
| `json_mb` | 556,0 |
| `json_ms` | 69,3 |
| `k_bos` | 0 |
| `k_dosya` | 14 |
| `k_eksik` | 3.063 |
| `k_kusur_yuzde` | 0,20 |
| `k_kusurlu` | 6.018 |
| `k_null` | 2.955 |
| `k_ort_dosya_mb` | 38,6 |
| `karar_satir` | 2.988.220 |
| `karar_yorum` | Broadcast, sort-merge’e göre ortalama süreyi 2,1 kat kısalttı (2.870,0 ms → 1.356,3 ms); shuffle yazması 32,73 MB → 0,09 MB. Büyük taraf ağda taşınmadı, H5’teki gibi yalnız küçük tablo kopyalandı. 200 shuffle bölümü 8’e göre 1,3 kat yavaştı: her bölüm ayrı bir görev açar ve bu veri boyutunda görev başlatma maliyeti işin kendisini aşar (kitin 8’e indirme gerekçesi). Kodda broadcast join ve 8 shuffle bölümü kalıyor. |
| `kart_gec` | 158 |
| `kart_gecerli` | 14.991 |
| `kart_gecersiz` | 9 |
| `kart_gonderilen` | 15.000 |
| `kart_kafka` | 15.042 |
| `kart_kayip` | 0 |
| `kart_kayip_yuzde` | 0 |
| `kart_pencere` | 14.991 |
| `kart_tekrar` | 42 |
| `kart_temiz` | 14.991 |
| `kart_temiz_tekrar` | 0 |
| `oran_ilk_oran` | 6,46 |
| `oran_ilk_rota` | `/yardim` |
| `oran_max` | 6,46 |
| `oran_min` | 6,34 |
| `ortam_tarih` | 3.12.2026 |
| `pq_dosya` | 120 |
| `pq_ort_kb` | 418,4 |
| `rota_kisa` | 5xx adedinde ilk: `/urun/{id}` (73.498 / 1.149.195); oranda ilk: `/yardim` (%6,46). |
| `rota_yorum` | `/urun/{id}` 1.149.195 istekte 73.498 hatayla adette ilk sıradadır; rotanın temiz trafikteki payı %38,5, hata oranı %6,40. Hata oranında en sorunlu rota: `/yardim` (153.191 istekte 9.899 hata, %6,46). İlk 10 rotanın hata oranları %6,34 ile %6,46 arasındadır. |
| `s8_med` | 2.666,6 |
| `s8_ort` | 2.870,0 |
| `s8_shuffle_mb` | 32,73 |
| `s8_strateji` | `SortMergeJoin` |
| `snappy_mb` | 40,6 |
| `snappy_ms` | 64,9 |
| `snappy_oran` | 7,3 |
| `t_gecersiz` | 6.011 |
| `t_ham` | 3.000.000 |
| `t_sure_dk` | 2,6 |
| `t_tekrar` | 5.769 |
| `t_temiz` | 2.988.220 |
| `tepe_en_uzun_s` | 16,1 |
| `tepe_geride` | 32 |
| `tepe_gonderilen` | 240.000 |
| `tepe_hiz` | 2.000 |
| `tepe_sure` | 120 |
| `tepe_yorum` | Saniyede 2.000 olayda 32 mikro-yığın 5 saniyelik tetiği aştı, en uzunu 16,1 saniye sürdü; 30 saniyelik hedefin altında kaldı ama birikim sürerse uyarı gecikir. Üretici bitince bekleyen veri işlendi ve temiz tabloya 239.809 olay girdi. |
| `uretici_tekrar` | 5.769 |
| `wm_hiz` | 50 |
| `wm_odun_yorum` | ölçümde kart oranında kayıp %0, %30 geç veride %0 oldu; 1 dakikalık watermark aynı veride %26,07 kaybettirdi. |
| `wm_sure` | 300 |
| `wm_yorum` | Kart oranında 10 dakikalık watermark hiçbir olayı atmadı. Kayıp sınırı (%1) karşılandı. %30 geç veride de 10 dakikalık watermark hiçbir olayı atmadı. Üreticinin geç olayları en fazla 10 dakika geç geldiği için hepsi watermark içinde kaldı. Aynı %30 geç veride 1 dakikalık watermark 3.907 olayı (%26,07) attı. Kaybolanların hepsi 60 saniyeden geç gelmişti; kısa watermark pencereyi yaklaşık 9 dakika erken kesinleştirir ama kayıp, kartın izin verdiği %1’in 26,1 katıdır. Pencere toplamı ile temiz tablo arasındaki fark: kart 0, gec30 0, gec30w1 6; fark, ikinci sorgunun watermark’ının da geç olay atmasından gelir. |
| `yb_cokme_kafka` | 3.206 |
| `yb_cokme_s` | 60 |
| `yb_gecerli` | 8.996 |
| `yb_kayip` | 0 |
| `yb_pencere` | 8.996 |
| `yb_sure` | 180 |
| `yb_tekrar` | 0 |
| `yb_temiz_tekil` | 8.996 |
| `yb_yorum` | Çökme hiçbir olayı kaybettirmedi, hiçbir olayı iki kez yazdırmadı. Spark yarıda kalan yığını checkpoint’ten yeniden yürüttü; Delta, `txnVersion` sayesinde daha önce yazılmış yığının ikinci commit’ini atladı. |
| `yb_yorum_kisa` | çökme ve yeniden başlatmada kaybolan da iki kez yazılan da olay olmadı. |
| `zirve_dip_kat` | 13,0 |
| `zirve_istek` | 238.843 |
| `zirve_saat_araligi` | 22.00–22.59 |
| `zstd_json_oran` | 6,1 |
| `zstd_mb` | 33,9 |
| `zstd_ms` | 85,3 |

## Eksik deney çıktıları

- yok

## Tutarlılık uyarıları

- yok

## Eksik ekran görüntüleri

- kanit/spark-ui-asamalar.png
- kanit/spark-ui-gorev-dagilimi.png

## Elle doldurulacak alanlar

- ⟪Ali soyadı⟫
- ⟪Ali öğrenci no⟫
- ⟪Ali’nin commit kimlikleri⟫
- ⟪Koray öğrenci no⟫
- ⟪Spark UI yorumu: aşamanın görev sayısı, ortanca ve en uzun görev süresi; fark büyükse çarpıklık⟫
- ⟪Yüksel öğrenci no⟫
- ⟪teslim commit kimliği⟫

## Değeri hesaplanamayan alanlar

- yok
