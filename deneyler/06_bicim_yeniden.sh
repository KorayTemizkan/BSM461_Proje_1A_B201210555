#!/usr/bin/env bash
# Biçim/kodek (Z2) ve dosya birleştirme (Z4) ölçümlerini düzeltilmiş betiklerle yeniden alır, sonra
# özeti üretip rapordaki ⟪…⟫ alanlarını doldurur. 04_toplu_3m.sh'nin ürettiği S3 tablolarını kullanır.
# İlk ölçümde aynı DataFrame tekrar çalıştırıldığı için Spark okuma aşamasını atlamıştı; o çıktılar
# kanit/toplu-3m/*-ilk.txt olarak saklanır. Süre: ~10 dk.
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi
DIZIN="$KANIT/toplu-3m"; mkdir -p "$DIZIN"
for f in bicim-olcumu dosya-birlestirme; do
  [ -f "$DIZIN/$f.txt" ] && [ ! -f "$DIZIN/$f-ilk.txt" ] && cp "$DIZIN/$f.txt" "$DIZIN/$f-ilk.txt"
done
yardim="S3'te toplu tablolar yoksa önce: sudo bash deneyler/04_toplu_3m.sh"
bilgi "1/3 Biçim ve kodek ölçümü (her ölçümde dosya yeniden okunur)"
dc exec -T spark spark-submit is/toplu_bicim_olcumu.py 2>&1 | tee "$DIZIN/bicim-olcumu.txt" || dur "Biçim ölçümü hata verdi. $yardim"
grep -q '^JSON | ' "$DIZIN/bicim-olcumu.txt" || dur "Biçim ölçümü sonuç yazmadı. $yardim"
bilgi "2/3 Dosya birleştirme ölçümü"
dc exec -T spark spark-submit is/toplu_performans_deneyi.py 2>&1 | tee "$DIZIN/dosya-birlestirme.txt" || dur "Birleştirme ölçümü hata verdi. $yardim"
grep -q '^sonra | ' "$DIZIN/dosya-birlestirme.txt" || dur "Birleştirme ölçümü sonuç yazmadı. $yardim"
bilgi "3/3 Özet ve rapor alanları"
python3 "$KOK/deneyler/ozet.py" --doldur
bilgi "Tamam → kanit/toplu-3m/bicim-olcumu.txt, dosya-birlestirme.txt, kanit/deney-ozeti.md"
