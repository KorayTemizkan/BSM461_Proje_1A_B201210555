# Sıfırdan çalıştırma testi (Adım 17)

Bu dosyayı `kanit/sifirdan-calistirma.md` olarak kopyalayıp doldurun.

- **Yapan:** 
- **Tarih:** 
- **İşletim sistemi ve sürümü:** 
- **Docker / Compose sürümü:** (`docker version --format '{{.Server.Version}}'`, `docker compose version --short`)
- **Klasör:** boş bir klasöre yeni `git clone`
- **Dal ve commit:** (`git rev-parse --abbrev-ref HEAD`, `git rev-parse --short HEAD`)

| README adımı | Komut | Sonuç (✅/❌) | Süre | Not |
|---|---|---|---|---|
| §1 Kurulum | `docker compose build araclar` | | | |
| §1 Kurulum | `docker compose --profile arama up -d --no-build` | | | |
| §1 Kurulum | `./dogrula.sh --tam` | | | |
| §2 Akış | Konu açma (8 bölüm) | | | |
| §2 Akış | `spark-submit is/akis_iskelet.py … --goster` | | | |
| §2 Akış | Üretici `--hiz 50 --sure 10` | | | |
| §2 Akış | `--bekleyeni-isle` | | | |
| §2 Arama | `curl … _count`, arama, toplama | | | |
| §3 Toplu | Üretici `--toplu 3000000 --gun 14` | | | |
| §3 Toplu | `spark-submit is/toplu_log.py --analiz-cikti kanit/toplu-3m` | | | |

## Karşılaşılan sorunlar

(README'deki adım çalışmadıysa: hata iletisi, ne yapıldı, README'de ne düzeltilmeli.)

## Sonuç

README'deki adımlarla sistem sıfırdan ayağa kalktı mı? 
