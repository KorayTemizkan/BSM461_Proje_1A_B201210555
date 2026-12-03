#!/usr/bin/env bash
# Z8 bölüm sayısı hesabı (Adım 11.1) ve Z11 tepe yük kırılma deneyi (Adım 14.2).
#  A) 1 ve 8 bölümlü konuya önceden 150.000 olay biriktirilir; akışın temizleme sorgusu bu birikimi eritir.
#     Mikro-yığın başına işlenen olay/s = bir bölümün (ve 8 bölümün) sürdürülebilir tüketim hızı.
#  B) Canlı tepe yükü: akış çalışırken üretici --hiz 2000 ile 120 s gönderir. Spark'ın "falling behind"
#     uyarıları (yığın süresi > 5 s tetik) ve en uzun yığın süresi kaydedilir. Süre: ~15 dk.
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi
BIRIKIM_HIZ=${BIRIKIM_HIZ:-5000}; BIRIKIM_SURE=${BIRIKIM_SURE:-30}
TEPE_HIZ=${TEPE_HIZ:-2000}; TEPE_SURE=${TEPE_SURE:-120}
DIZIN="$KANIT/bolum-kapasitesi"; mkdir -p "$DIZIN"

for bolum in 1 8; do
  deney="bk-p$bolum-$KIMLIK"; konu="web-loglari-bk-p$bolum-$KIMLIK"
  bilgi "A) $bolum bölüm · $((BIRIKIM_HIZ * BIRIKIM_SURE)) olay biriktiriliyor"
  konu_ac "$konu" "$bolum"
  uretici "$DIZIN/$deney-uretici.log" --konu "$konu" --hiz "$BIRIKIM_HIZ" --sure "$BIRIKIM_SURE"
  bilgi "Birikim eritiliyor ($gonderilen olay)"
  sonuc_json is/deney_tuketim_hizi.py "$DIZIN/$deney-hiz.log" "$DIZIN/$deney-hiz.json" \
    --deney "$deney" --konu "$konu"
done

deney="tepe-$KIMLIK"; konu="web-loglari-tepe-$KIMLIK"
bilgi "B) Canlı tepe yükü · 8 bölüm · ${TEPE_HIZ} olay/s × ${TEPE_SURE} s"
konu_ac "$konu" 8
akis_baslat "$deney" "$konu" "$DIZIN/$deney-akis.log"
uretici "$DIZIN/$deney-uretici.log" --konu "$konu" --hiz "$TEPE_HIZ" --sure "$TEPE_SURE"
uretim_bitti=$(date +%s)
sleep 60
akis_durdur "$deney" INT
bekleyeni_isle "$deney" "$konu" "$DIZIN/$deney-bekleyen.log"
geride=$(grep -c "falling behind" "$DIZIN/$deney-akis.log" || true)
en_uzun=$( (grep -o "spent [0-9]* milliseconds" "$DIZIN/$deney-akis.log" || true) | tr -dc '0-9\n' | sort -n | tail -1)
cat >"$DIZIN/$deney-ozet.csv" <<CSV
deney,hiz,sure_s,uretici_gonderilen,temiz_tekil_akis,pencere_sayimi_akis,geride_kalan_yigin,en_uzun_yigin_ms
$deney,$TEPE_HIZ,$TEPE_SURE,$gonderilen,$temiz_tekil,$pencere_sayimi,$geride,${en_uzun:-0}
CSV
bilgi "Bölüm kapasitesi ve tepe yük tamam → $DIZIN/"
