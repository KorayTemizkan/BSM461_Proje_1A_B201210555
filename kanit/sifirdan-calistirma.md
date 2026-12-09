# Sıfırdan çalıştırma testi (Adım 17)

- **Yapan:** Ali Elhuseyin
- **Tarih:** 2026-12-03
- **İşletim sistemi ve sürümü:** Windows 11 Pro (WSL2 · Ubuntu 24.04 LTS)
- **Docker / Compose sürümü:** Docker 29.10.1 / Compose 5.8.1
- **Klasör:** `~/bsm461-sifirdan/BSM461_Proje_1A_B201210555` (boş klasöre yeni `git clone`)
- **Dal:** `koray/grup-incelemesi`

| README adımı | Komut | Sonuç (✅/❌) | Süre | Not |
|---|---|---|---|---|
| §1 Kurulum | `sudo docker compose build araclar` | ✅ | 4m 7s | `bsm461-araclar:2` sorunsuz derlendi |
| §1 Kurulum | `sudo docker compose --profile arama up -d --no-build` | ✅ | 30m 19s | İlk imaj indirmeleri dahil; tüm servisler `healthy` / `Up` |
| §1 Kurulum | `sudo ./dogrula.sh --tam` | ✅ | 6m 30s | Kafka, S3, DuckDB, ES, Spark, Delta hepsi ✅ (`kanit/ortam.png`) |
| §2 Akış | Konu açma, akış işi, üretici, yeniden başlatma | ✅ | — | `deneyler/01_watermark.sh`, `02_yeniden_baslatma.sh`, `03_bolum_kapasitesi.sh` ile doğrulandı |
| §3 Toplu | 3M olay / 14 gün üretimi ve `toplu_log.py` | ✅ | — | `deneyler/04_toplu_3m.sh` ile çalıştırıldı; `kanit/toplu-3m/` ve `kanit/explain-toplu-3m.txt` oluştu |

## Karşılaşılan sorunlar

- `analiz/grafikler.py` satır 57'de (`eksen.text(..., rota, ...)`) `matplotlib 3.9.2` + `numpy 2.x` ortamında `TypeError: only 0-dimensional arrays can be converted to Python scalars` hatası alındı. Kategorik `rota` etiketi yerine sayısal indeks (`enumerate`) kullanılarak düzeltildi ve grafikler sorunsuz üretildi.

## Sonuç

README'deki adımlarla sistem boş bir klasörde sıfırdan ayağa kalktı; `dogrula.sh --tam` ve tüm deneyler başarıyla tamamlandı (`kanit/deney-ozeti.md`).
