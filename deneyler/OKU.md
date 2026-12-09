# Deneyler — çalıştırma rehberi

Bu klasördeki betikler raporun ölçüm isteyen bütün eksiklerini tek komutla tamamlar. Betikleri Claude hazırladı (rapor Bölüm 12); **çalıştıran, ekran görüntülerini alan, sonuçları kontrol edip commit'leyen kişi sensin.** Sunumda bu deneyler sana sorulabilir; her deneyin neyi neden ölçtüğü aşağıda.

| Betik | Rapor | Ne ölçer | Süre |
|---|---|---|---|
| `00_ortam.sh` | Ek B | `dogrula.sh --tam` çıktısı | 2–5 dk |
| `01_watermark.sh` | Z8 (🔴) | Aynı 5 dakikada kart oranı (%1), %30 ve %30 + 1 dk watermark ile kaç olayın sayıma girmediği | ~30 dk |
| `02_yeniden_baslatma.sh` | Z8, Z11 | Akış veri işlerken `SIGKILL` ile çöker, aynı checkpoint'le döner: olay kayboldu mu, iki kez yazıldı mı | ~8 dk |
| `03_bolum_kapasitesi.sh` | Z8, Z11 | Bir ve sekiz Kafka bölümünün saniyede kaç olay eritebildiği; saniyede 2.000 olayla canlı tepe yükü | ~15 dk |
| `04_toplu_3m.sh` | Z2, Z4, Z5, Z10 | 3 milyon olay / 14 gün: kirli veri, JSON–Parquet–kodek, dosya düzeni, toplu iş ve planı, broadcast kararı, iki grafik | 25–45 dk |
| `05_spark_ui.sh` | Z5 | Spark UI ekran görüntüleri için performans deneyini UI açıkken tekrar koşar | ~10 dk |
| `06_bicim_yeniden.sh` | Z2, Z4 | Biçim/kodek ve dosya birleştirme süresini düzeltilmiş betiklerle yeniden ölçer, raporu doldurur | ~10 dk |
| `ozet.py` | hepsi | Sonuçları `kanit/deney-ozeti.md`'de toplar, `kanit/olcumler.csv`'ye ekler, `--doldur` ile rapordaki ⟪…⟫ alanlarını doldurur | saniyeler |

## Önkoşullar

- Docker'a en az 6 GB bellek, diskte en az 10 GB boş yer.
- Depoya yazma iznin olmalı. Koray seni GitHub'da **Settings → Collaborators → Add people** ile eklesin, e-postadaki daveti kabul et.
- Bilgisayar ~2 saat uykuya geçmemeli (ekran kilidi sorun değil).

## 1. Sıfırdan kur ve kuruluşu kaydet (Adım 17 · "kodu en az yazan üye")

Yönerge README'nin sıfırdan çalıştığını kodu en az yazan üyenin denemesini istiyor. Deneyleri de bu temiz kopyada çalıştır, iki iş birden biter.

```bash
mkdir ~/bsm461-sifirdan && cd ~/bsm461-sifirdan
git clone -b koray/grup-incelemesi https://github.com/KorayTemizkan/BSM461_Proje_1A_B201210555.git
cd BSM461_Proje_1A_B201210555
git config user.name "Ali Soyadın"          # GitHub hesabındaki ad
git config user.email "github-epostan@ornek.com"
cp deneyler/sifirdan-calistirma-sablon.md kanit/sifirdan-calistirma.md
```

Kitin başka bir klasörde açık bir kopyası çalışıyorsa önce orada `sudo docker compose down` (kapsayıcı adları aynı). Sonra **yalnız README Bölüm 1–3'teki komutları** sırayla uygula ve her adımın sonucunu `kanit/sifirdan-calistirma.md`'ye yaz. Bir adım README'deki gibi çalışmazsa ne yaptığını not et; README'de düzeltilmesi gereken yeri grubu haber ver.

## 2. Deneyleri çalıştır

```bash
bash deneyler/hepsi.sh 2>&1 | tee deney-calistirma.log
```

Docker komutların `sudo` istiyorsa betiği de `sudo bash deneyler/hepsi.sh …` ile çalıştır; betik bitince kanıt dosyalarını sana geri verir. Yarıda kalırsa kalan betiği tek başına çalıştırabilirsin (ör. `bash deneyler/04_toplu_3m.sh`). Bir betiği yeniden çalıştırmak sorun değil: her koşu yeni bir deney adı alır, `ozet.py` en son koşuyu kullanır.

## 3. Ekran görüntüleri

1. `./dogrula.sh --tam` çıktısı → **`kanit/ortam.png`** (bütün satırlar ✅).
2. `bash deneyler/05_spark_ui.sh` çalışırken tarayıcıda `http://localhost:4040`:
   - **Stages** sekmesi → **`kanit/spark-ui-asamalar.png`**
   - Görev sayısı en yüksek aşamaya tıkla → **Summary Metrics** tablosu → **`kanit/spark-ui-gorev-dagilimi.png`**

## 4. Raporu doldur

```bash
python3 deneyler/ozet.py --doldur
```

Önce `kanit/deney-ozeti.md`'yi oku: "Eksik deney çıktıları", "Tutarlılık uyarıları" ve "Değeri hesaplanamayan alanlar" boş olmalı. Uyarı varsa durup grupla konuş; rapordaki ilgili cümle o sonuca göre değişmeli. Sonra elle doldurulacak alanları `belgeler/rapor.md` ve `belgeler/sunum.md`'de değiştir (`grep -n "⟪" belgeler/*.md` hepsini gösterir):

- `⟪Ali soyadı⟫`, `⟪… öğrenci no⟫` — üç üyenin numarası (grup kodu en küçük numaradır).
- `⟪Spark UI yorumu: …⟫` — kendi ekran görüntüne bakarak tek cümle: "Bu aşamada N görev vardı; ortanca görev X s, en uzun görev Y s sürdü; fark küçük, çarpıklık yok" gibi.
- `⟪Ali’nin commit kimlikleri⟫` — 5. adımdaki push'tan sonra `git log --author="Ali" --format=%h` çıktısı.
- `⟪teslim commit kimliği⟫` — teslim günü, en son (bkz. 6).

## 5. Commit ve push

```bash
git add kanit deneyler belgeler README.md
git status                     # kanit/ altında yeni CSV, JSON, günlük ve PNG'ler görünmeli
git commit -m "Watermark, yeniden başlatma, kapasite ve 3M toplu deneylerinin sonuçları

Deneyler: ./deneyler/hepsi.sh (betikler Claude ile hazırlandı, rapor Bölüm 12).
Sıfırdan çalıştırma testi: kanit/sifirdan-calistirma.md"
git push
```

## Ölçüm düzeltmesi (4 Aralık)

İlk koşudaki biçim ve dosya birleştirme süreleri geçersizdi: betikler aynı DataFrame'i tekrar çalıştırdığı için Spark ilk koşunun shuffle çıktısını yeniden kullanıp **dosya okuma aşamasını atlıyordu** (556 MB JSON ile 34 MB Parquet aynı ~70 ms'de "bitiyordu"). Betikler düzeltildi, ölçüm yeniden alındı (`555ec62`); ilk çıktılar `kanit/toplu-3m/*-ilk.txt` olarak duruyor. Yüksel'in 10.000 satırlık pilotundaki 34 süre satırı aynı hatayla ölçüldüğü için `kanit/olcumler.csv`'de `geçersiz` işaretli. Bölüm kapasitesi hesabındaki hata (kısmi son yığının hıza katılması) mevcut kanıttan düzeltildi.

Yeniden ölçümde Parquet kodekleri arasındaki süre farkı koşudan koşuya oynamanın içinde kaldı (örneğin Snappy 0,5–2,4 s). Rapor bu yüzden kodekler arasında hız iddiası kurmaz; arşiv kodeği boyuta göre seçilir. Yeniden ölçüm gerekirse:

```bash
sudo bash deneyler/06_bicim_yeniden.sh 2>&1 | tee bicim-yeniden.log
```

## Sayı kontrolü (Adım 16.5, yeniden ölçümden sonra)

Yönerge: "Bütün sayıları `kanit/olcumler.csv` ile karşılaştırın: raporda olup ölçümde olmayan sayı kalmasın." Rapordaki her sayıyı tabloda arayan betik:

```bash
python deneyler/sayi_kontrol.py > sayi-kontrolu.txt
# bilgisayarda Python yoksa: docker compose exec -T araclar python deneyler/sayi_kontrol.py > sayi-kontrolu.txt
```

Çıktının ilk bölümü tabloda bulunamayan sayılar, ikinci bölümü gözle bakılacak küçük tam sayılardır. Her biri için karar ver:

| Sayı ne? | Ne yapılır |
|---|---|
| Ölçüm, tabloda yok | `olcumler.csv`'ye kaynak dosyasıyla bir satır ekle (`tur`: `ölçüm`) |
| Hesap (ör. 214 bin = 3 milyon ÷ 14) | Girdileri tabloda mı bak; hesabı da satır olarak ekle (`tur`: `hesap`) |
| Yapılandırma, tanım (8 bölüm, 5 s tetik, 500–599) | Bir şey gerekmez |
| Kaynağı yok | Raporu düzelt ya da sayıyı çıkar; grupla konuş |

`olcumler.csv`'yi Excel'de açma (Türkçe Excel ayırıcıyı ve karakterleri bozar); VS Code gibi bir metin düzenleyici kullan. Virgül içeren alanı çift tırnağa al. `sayi-kontrolu.txt` çalışma dosyasıdır, commit'lenmez.

## Teslim günü (11 Aralık 23.59'dan önce)

1. Herkes son hâli okusun. Katkı beyanını her üye kendi GitHub hesabından onaylasın: rapordaki kendi imza satırındaki çizgiyi `Onaylıyorum, <tarih>` yapıp commit'lesin. Böylece onay depoda kişinin adıyla görünür.
2. PR'ı `main`'e birleştirin.
3. `git tag teslim && git push origin teslim` → `git rev-parse teslim` çıktısını kapaktaki `⟪teslim commit kimliği⟫` yerine yaz.
4. `python belgeler/pdf_uret.py` → doldurulmamış alan ya da eksik görsel varsa durur ve listeler.
5. SABIS'e **iki dosya**: `belgeler/BSM461_Proje_1A_B201210555.pdf` (katkı beyanı son sayfada) ve `belgeler/BSM461_Proje_1A_B201210555_sunum.pdf`. Grubun yalnız bir üyesi yükler.

## Sunumda sorulabilecekler

- **İlk biçim ölçümü neden geçersizdi?** Aynı DataFrame'e ikinci kez `collect()` denince Spark ilk koşunun shuffle dosyalarını yeniden kullanır ve okuma aşamasını atlar (Spark UI'da o aşama "skipped" görünür). Ölçülen yalnız son toplama aşamasıydı; 556 MB JSON ile 34 MB Parquet'in aynı ~70 ms'de bitmesi bunu ele verdi. Düzeltmede her koşuda dosya yeniden okunur ve sorgu baştan kurulur. Dosya boyutları bu hatadan etkilenmedi.
- **Watermark neden 10 dakika?** Kart: olayların %1'i en fazla 10 dakika geç gelir, kayıp sınırı %1. 10 dakika bu olayların hepsini içeride tutmayı hedefler; ne kadar tuttuğunu rapordaki watermark tablosundan (Tablo 7) söyle. 1 dakikalık koşu kısa watermark'ın bedelini gösterir: sonucu erken kesinleştirir ama geç olayları atar. 30 saniyelik uyarıyı `update` kipi korur: uyarı pencere kesinleşmeden ilk yığında çıkar.
- **Kafka'daki mesaj neden "gönderilen"den fazla?** Üretici bazı olayları bilerek iki kez gönderir, "gönderilen"e katmaz. Spark ham JSON'un SHA-256'sını `olay_id` yapıp watermark içinde tekilleştirir; temiz tabloda iki kez yazılan olay sayısı `deney-ozeti.md`'de.
- **Çökmeden sonra ne oldu, neden?** Sayılar yeniden başlatma deneyinde. Mekanizma: checkpoint Kafka'da nereye kadar okunduğunu tutar (tek başına en az bir kez); Delta her yığını `txnAppId`/`txnVersion` ile yazar, aynı yığın yeniden yürüse de ikinci commit atlanır. İkisi birlikte tam bir kez.
- **Bölüm sayısı nasıl hesaplandı?** Tek bölümlü konuya biriktirilen olayların eritilme hızı = bir bölümün hızı. Gereken bölüm = ⌈12.000 ÷ o hız⌉, üstüne %50 pay.
- **Broadcast join ne kazandırdı?** IP tablosu küçük; her göreve kopyalanır, 3 milyon satırlık taraf ağda taşınmaz. Süre ve shuffle yazması farkı rapordaki performans tablosunda (Tablo 6). Broadcast kapalıyken Spark iki tarafı da IP'ye göre shuffle edip sıralar (SortMergeJoin).
- **Kirli kayıtlara ne yaptınız?** Atıyoruz; eksik `durum`/`sure_ms` tahmin edilemez, varsayılan değer hata oranını bozar. Tekrarlar tek örneğe iner.
