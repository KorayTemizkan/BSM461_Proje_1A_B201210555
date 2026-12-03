#!/usr/bin/env bash
# Ortam kanıtı (Adım 2 · rapor Ek B): dogrula.sh --tam çıktısını kanit/ortam.txt'ye yazar.
# Ekran görüntüsünü siz alıp kanit/ortam.png olarak kaydedin.
source "$(dirname "$0")/ortak.sh"
kit_hazir_mi

bilgi "dogrula.sh --tam çalışıyor (ilk seferde birkaç dakika sürebilir)"
{
  echo "# dogrula.sh --tam · $(zaman) · $(uname -sr) · $(nproc) çekirdek"
  "${DOCKER[@]}" version --format 'Docker {{.Server.Version}}'
  dc version --short | sed 's/^/Compose /'
  ./dogrula.sh --tam
} 2>&1 | tee "$KANIT/ortam.txt"

cat <<'NOT'

────────────────────────────────────────────────────────────────────
 Şimdi bu terminal penceresinin ekran görüntüsünü alın ve
   kanit/ortam.png
 adıyla kaydedin. (Yönerge Adım 2: "dogrula.sh --tam çıktısının
 ekran görüntüsü".) Bütün satırlar ✅ olmalı.
────────────────────────────────────────────────────────────────────
NOT
