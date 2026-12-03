#!/usr/bin/env bash
# Toplu hat büyük veride (Adım 6, 8, 13): 3.000.000 olay, 14 gün. Z2, Z4, Z5, Z10 ölçümlerini yeniler.
#  1 veri üretimi · 2 kit iskeleti bir kez (Adım 6.2) · 3 kirli veri sayımı · 4 toplu iş + explain
#  5 iki grafik · 6 biçim/kodek ve dosya birleştirme ölçümü · 7 performans kararı (broadcast / sort-merge / 200 bölüm)
# DİKKAT: s3://ham/log/ altındaki eski ham loglar silinip yeniden yazılır (grup kodu aynı veriyi üretir).
# Süre: bilgisayara göre 25–45 dk.
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi
TOPLU=${TOPLU:-3000000}; GUN=${GUN:-14}
DIZIN="$KANIT/toplu-3m"; mkdir -p "$DIZIN"
SURELER="$DIZIN/sureler.csv"; echo "adim,saniye" >"$SURELER"

adim() {  # ad işlev → işlevi çalıştırır, süresini sureler.csv'ye yazar
  local bas; bas=$(date +%s)
  "$2"
  echo "$1,$(( $(date +%s) - bas ))" >>"$SURELER"
}
json_ayir() { grep -m1 '^SONUC_JSON ' "$1" | sed 's/^SONUC_JSON //' >"$2"; [ -s "$2" ] || dur "Sonuç yok: $1"; }

uretim()     { dc exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --toplu "$TOPLU" --gun "$GUN" 2>&1 | tee "$DIZIN/uretici.log"; }
iskelet()    { dc exec -T spark spark-submit is/toplu_is.py --sablon log 2>&1 | tee "$DIZIN/toplu-is-iskelet.txt"; }
kalite()     { dc exec -T araclar python analiz/kalite_s3.py --cikti kanit/toplu-3m/veri-kalitesi.csv 2>&1 | tee "$DIZIN/kalite.log"; }
toplu_is()   { dc exec -T spark spark-submit is/toplu_log.py --analiz-cikti kanit/toplu-3m 2>&1 | tee "$KANIT/explain-toplu-3m.txt"; }
bicim()      { dc exec -T spark spark-submit is/toplu_bicim_olcumu.py 2>&1 | tee "$DIZIN/bicim-olcumu.txt"; }
birlestir()  { dc exec -T spark spark-submit is/toplu_performans_deneyi.py 2>&1 | tee "$DIZIN/dosya-birlestirme.txt"; }
karar()      { dc exec -T spark spark-submit is/toplu_karar_deneyi.py 2>&1 | tee "$KANIT/explain-karar-deneyi.txt"; }
grafikler() {
  if python3 -c "import matplotlib" 2>/dev/null; then
    python3 analiz/grafikler.py kanit/toplu-3m kanit/toplu-3m
  else
    dc exec -T araclar sh -c "pip install -q matplotlib==3.9.2 && python analiz/grafikler.py kanit/toplu-3m kanit/toplu-3m"
  fi
}

bilgi "1/7 Toplu veri: $TOPLU olay, $GUN gün";                  adim uretim uretim
bilgi "2/7 Kit iskeleti bir kez (Adım 6.2)";                    adim iskelet iskelet
bilgi "3/7 Kirli veri sayımı (S3'teki ham JSONL)";              adim kalite kalite
json_ayir "$DIZIN/kalite.log" "$DIZIN/kalite.json"
bilgi "4/7 Toplu iş: tekilleştirme, doğrulama, IP join, Parquet + Delta, iki soru, explain"
adim toplu_log toplu_is
sahiplik_duzelt /kit/kanit/toplu-3m
bilgi "5/7 İki grafik";                                         adim grafik grafikler
sahiplik_duzelt /kit/kanit/toplu-3m
bilgi "6/7 Biçim ve kodek ölçümü, dosya birleştirme";           adim bicim bicim; adim birlestirme birlestir
bilgi "7/7 Performans kararı: broadcast-8 / sortmerge-8 / broadcast-200 · 1 ısınma + 5 tur"
adim karar karar
json_ayir "$KANIT/explain-karar-deneyi.txt" "$DIZIN/karar-deneyi.json"
bilgi "Toplu hat tamam → kanit/toplu-3m/, kanit/explain-toplu-3m.txt, kanit/explain-karar-deneyi.txt"
