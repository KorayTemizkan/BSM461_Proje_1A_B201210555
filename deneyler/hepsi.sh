#!/usr/bin/env bash
# Bütün deneyleri sırayla çalıştırır, sonra özeti ve ölçüm tablosunu üretir. Toplam ~1,5–2 saat.
# Bilgisayar uykuya geçmesin. Yarıda kalırsa tek tek de çalıştırabilirsiniz: deneyler/0X_….sh
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi
export KIMLIK
bas=$(date +%s)
bash "$KOK/deneyler/00_ortam.sh"
bash "$KOK/deneyler/01_watermark.sh"
bash "$KOK/deneyler/02_yeniden_baslatma.sh"
bash "$KOK/deneyler/03_bolum_kapasitesi.sh"
bash "$KOK/deneyler/04_toplu_3m.sh"
python3 "$KOK/deneyler/ozet.py"
bilgi "Bütün deneyler $(( ($(date +%s) - bas) / 60 )) dakikada bitti."
cat <<'NOT'

Sırada (deneyler/OKU.md, "Bitince"):
  1. bash deneyler/05_spark_ui.sh  → kanit/spark-ui-asamalar.png, kanit/spark-ui-gorev-dagilimi.png
  2. ./dogrula.sh --tam ekran görüntüsü → kanit/ortam.png
  3. kanit/deney-ozeti.md dosyasını okuyun; python3 deneyler/ozet.py --doldur ile rapordaki ⟪…⟫ alanlarını doldurun
  4. git add + commit + push (OKU.md'deki komutlar)
NOT
