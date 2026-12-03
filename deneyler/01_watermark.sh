#!/usr/bin/env bash
# Z8 watermark deneyi (Adım 11.4): aynı sürede üç koşu.
#   kart     · senaryo kartındaki geç oranı (%1), watermark 10 dk  → seçtiğimiz ayar
#   gec30    · --gec-orani 0.3,                   watermark 10 dk  → yönergenin istediği ikinci koşu
#   gec30-w1 · --gec-orani 0.3,                   watermark 1 dk   → kısa watermark'ın bedeli (ödünleşim)
# Her koşuda: üreticinin gönderdiği, Kafka'daki, doğrulamadan geçen tekil, temiz Delta'ya giren ve
# pencerelerde sayılan olaylar; kaybolan olayların gecikme dağılımı. Süre: koşu başına ~8–10 dk.
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi
SURE=${SURE:-300}   # üretici kaç saniye çalışsın
HIZ=${HIZ:-50}      # saniyede olay
DIZIN="$KANIT/watermark"; mkdir -p "$DIZIN"
CSV="$KANIT/watermark-deneyi.csv"
[ -f "$CSV" ] || echo "kosu,deney,gec_orani,watermark,sure_s,hiz,uretici_gonderilen,kafka_uc_ofset,temiz_tekil_akis,pencere_sayimi_akis" >"$CSV"

kos() {  # ad gec_orani(kart=boş) watermark
  local ad=$1 oran=$2 wm=$3
  local deney="wm-$ad-$KIMLIK" konu="web-loglari-wm-$ad-$KIMLIK"
  local oran_arg=(); [ -n "$oran" ] && oran_arg=(--gec-orani "$oran")
  bilgi "Koşu $ad · geç oranı ${oran:-kart} · watermark $wm · ${SURE} s × ${HIZ} olay/s"
  konu_ac "$konu" 8
  akis_baslat "$deney" "$konu" "$DIZIN/$deney-akis.log" --watermark "$wm"
  uretici "$DIZIN/$deney-uretici.log" --konu "$konu" --hiz "$HIZ" --sure "$SURE" ${oran_arg[@]+"${oran_arg[@]}"}
  bilgi "Üretici $gonderilen olay gönderdi; akışın yetişmesi için 30 s bekleniyor"
  sleep 30
  akis_durdur "$deney" INT
  bekleyeni_isle "$deney" "$konu" "$DIZIN/$deney-bekleyen.log" --watermark "$wm"
  local uc; uc=$(uc_ofset_toplami "$konu")
  sonuc_json is/deney_kafka_sayim.py "$DIZIN/$deney-sayim.log" "$DIZIN/$deney-sayim.json" \
    --deney "$deney" --konu "$konu"
  echo "$ad,$deney,${oran:-kart},$wm,$SURE,$HIZ,$gonderilen,$uc,$temiz_tekil,$pencere_sayimi" >>"$CSV"
  bilgi "Koşu $ad bitti · gönderilen $gonderilen · Kafka $uc · temiz $temiz_tekil · pencere $pencere_sayimi"
}

kos kart "" "10 minutes"
kos gec30 0.3 "10 minutes"
kos gec30-w1 0.3 "1 minute"
bilgi "Watermark deneyi tamam → $CSV ve $DIZIN/"
