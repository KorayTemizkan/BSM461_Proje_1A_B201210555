#!/usr/bin/env bash
# Spark UI ekran görüntüleri (Adım 8.3): bilgisayarın başındayken çalıştırın. 04'ten sonra.
# Performans deneyi Spark UI açıkken yeniden koşar ve sonunda UI'ı 5 dakika açık tutar.
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi
cat <<'NOT'
────────────────────────────────────────────────────────────────────────────
 Tarayıcıda http://localhost:4040 adresini açın. İş bitince UI 5 dk açık kalır.
  1) "Stages" sekmesi → bütün aşamalar görünürken ekran görüntüsü:
        kanit/spark-ui-asamalar.png
  2) Görev sayısı en yüksek aşamanın adına tıklayın → "Summary Metrics for …
     Completed Tasks" tablosu (Duration satırı: min / 25. / ortanca / 75. / max):
        kanit/spark-ui-gorev-dagilimi.png
  3) "SQL / DataFrame" sekmesinde bir sortmerge-8 sorgusunun şeması (isteğe bağlı):
        kanit/spark-ui-sortmerge.png
────────────────────────────────────────────────────────────────────────────
NOT
dc exec -T spark spark-submit is/toplu_karar_deneyi.py --ui-bekle 300 2>&1 | tee "$KANIT/toplu-3m/karar-deneyi-ui.log"
ls -1 "$KANIT"/spark-ui-*.png 2>/dev/null || echo "⚠️  kanit/spark-ui-*.png bulunamadı — ekran görüntülerini kaydetmeyi unutmayın."
