#!/usr/bin/env bash
# Z8 yeniden başlatma deneyi (Adım 11.5–11.6): --cikti s3 ile çalışan akış, üretici veri gönderirken
# SIGKILL ile çökertilir (terminali kapatmak/elektrik kesilmesi gibi), aynı deney adıyla yeniden başlatılır.
# Ölçülen: kaybolan olay, temiz Delta'da iki kez yazılan olay_id, pencere toplamı. Süre: ~8 dk.
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi
SURE=${SURE:-180}; HIZ=${HIZ:-50}; COKME=${COKME:-60}
DIZIN="$KANIT/yeniden-baslatma"; mkdir -p "$DIZIN"
deney="yb-$KIMLIK"; konu="web-loglari-yb-$KIMLIK"

bilgi "Yeniden başlatma deneyi · $deney · üretici ${SURE} s, çökme ${COKME}. saniyede"
konu_ac "$konu" 8
akis_baslat "$deney" "$konu" "$DIZIN/$deney-akis-1.log" --cikti s3
dc exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --kafka-anahtar ip-yol \
  --konu "$konu" --hiz "$HIZ" --sure "$SURE" >"$DIZIN/$deney-uretici.log" 2>&1 &
URETICI_PID=$!
sleep "$COKME"
ofset_cokme=$(uc_ofset_toplami "$konu")
cokme_zamani=$(zaman)
bilgi "Çökme: SIGKILL (Kafka'da o an $ofset_cokme mesaj)"
akis_durdur "$deney" KILL
sleep 15
bilgi "Aynı deney adı ve checkpoint ile yeniden başlatılıyor"
akis_baslat "$deney" "$konu" "$DIZIN/$deney-akis-2.log" --cikti s3
wait "$URETICI_PID" || dur "Üretici hata verdi"
gonderilen=$(uretici_toplami "$DIZIN/$deney-uretici.log")
sleep 30
akis_durdur "$deney" INT
bekleyeni_isle "$deney" "$konu" "$DIZIN/$deney-bekleyen.log" --cikti s3
uc=$(uc_ofset_toplami "$konu")
sonuc_json is/deney_kafka_sayim.py "$DIZIN/$deney-sayim.log" "$DIZIN/$deney-sayim.json" \
  --deney "$deney" --konu "$konu"
cat >"$KANIT/yeniden-baslatma.csv" <<CSV
deney,sure_s,hiz,cokme_s,uretici_gonderilen,kafka_uc_ofset,cokme_aninda_kafka,cokme_zamani,temiz_tekil_akis,pencere_sayimi_akis
$deney,$SURE,$HIZ,$COKME,$gonderilen,$uc,$ofset_cokme,$cokme_zamani,$temiz_tekil,$pencere_sayimi
CSV
bilgi "Yeniden başlatma tamam → kanit/yeniden-baslatma.csv · $DIZIN/$deney-sayim.json"
