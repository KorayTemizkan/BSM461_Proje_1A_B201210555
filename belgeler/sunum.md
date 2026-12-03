# Web sunucu log analizi

**BSM461 · Şube 1A · B201210555 · Şablon 1**

![Akış ve toplu hatların ortak omurgası](mimari.svg)

Koray Temizkan · Yüksel Çoban · Ali ⟪Ali soyadı⟫

**0–2. dakika · Anlatan: Koray Temizkan** — her kutuda ne var

<!-- sayfa -->

# İki karar, ölçümleriyle

**2–5. dakika · Anlatan: Koray Temizkan (bölümleme), Ali ⟪Ali soyadı⟫ (watermark)**

| Karar | Ölçüm |
|---|---|
| 8 Kafka bölümü, IP–yol anahtarı | En dolu bölüm ÷ ortalama: IP **1,72**, yol **2,07**, IP–yol **1,32** (sıcak nokta sınırı 1,5). Bir bölüm **⟪bk1_hiz⟫ olay/s** eritiyor → tepe 12.000 olay/s için en az **⟪bk_min_bolum⟫** bölüm. |
| 10 dakika watermark, 20 s pencere | Aynı süre, %30 geç veri: 10 dk watermark **%⟪gec30_kayip_yuzde⟫**, 1 dk watermark **%⟪gec30w1_kayip_yuzde⟫** olay kaybetti. Kart oranında kayıp **%⟪kart_kayip_yuzde⟫** (sınır %1). |

Uyarı `update` kipinde pencere kesinleşmeden çıkar: Kafka onayından konsol uyarısına **21,863 s** (hedef 30 s).

<!-- sayfa -->

# Akışı çalışırken göster

**5–7. dakika · Canlı demo · Anlatan: Koray Temizkan**

1. Yeni `demo` kimliğiyle Spark akışını `--goster` ve Elasticsearch çıkışıyla başlat.
2. İkinci terminalden B201210555 üreticisini çalıştır. Konsolda pencere ve rota güncellemelerini göster.
3. Aynı deneyin Elasticsearch indeksinde 5xx aramasını ve rota toplamasını çalıştır.

**Kayıtlı demo çıktısı** · `5xx eşiği · 50/50 · %100`

Canlı gösterim aksarsa yedek ekran kaydına geçilir. Kanıtlar `kanit/uyari-akis.log`, `kanit/es-arama.json` ve `kanit/es-toplama.json` dosyalarında.

<!-- sayfa -->

# Nerede kırılır?

**7–9. dakika · Anlatan: Yüksel Çoban**

| Deney | Ne oldu |
|---|---|
| Spark 3.010.000 satırı yazarken `Ctrl+C` | Delta: **sürüm 0 · 1.000 satır okunabildi** · Parquet: **`UNABLE_TO_INFER_SCHEMA`** |
| Akış işi `SIGKILL` ile çöktü, aynı checkpoint’le döndü | Kaybolan olay **⟪yb_kayip⟫**, iki kez yazılan olay **⟪yb_tekrar⟫** |
| Tepe yük: ⟪tepe_hiz⟫ olay/s | ⟪tepe_geride⟫ mikro-yığın 5 s tetiği aştı, en uzunu ⟪tepe_en_uzun_s⟫ s |

Delta’nın commit günlüğü yarım yazımı görünmez kılar. Checkpoint ve idempotent Delta yazımı çökmeden sonra her olayı bir kez sayar.

<!-- sayfa -->

# 14 günde trafik ve hatalar

**9–10. dakika · 3 milyon olay · Anlatan: Ali ⟪Ali soyadı⟫**

![HTTP 5xx adedine göre rotalar](../kanit/toplu-3m/rota-5xx.png)

⟪rota_kisa⟫ En yoğun saat ⟪zirve_saat_araligi⟫ (⟪zirve_istek⟫ istek).

<!-- sayfa -->

# Sorular

**10–12. dakika · Herkes cevaplar**

| Senaryo hedefi | Yerel kanıt |
|---|---|
| 30 saniyede uyarı | 21,863 saniye, bir koşu |
| Geç veriden kayıp ≤ %1 | Kart oranında %⟪kart_kayip_yuzde⟫ |
| Servis p99 ≤ 2.000 ms | Arama 8,082 ms, toplama 15,653 ms, her biri 100 tekrar |
| 30 günlük ham saklama | Yaklaşık 690 GB ham JSONL; Zstandard Parquet’te JSON boyutunun %⟪zstd_json_oran⟫ kadarı |

[Proje deposu](https://github.com/KorayTemizkan/BSM461_Proje_1A_B201210555)
