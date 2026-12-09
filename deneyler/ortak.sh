#!/usr/bin/env bash
# Deney betiklerinin ortak yardımcıları. Tek başına çalıştırılmaz; diğer betikler `source` eder.
set -euo pipefail

KOK="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$KOK"
GRUP=B201210555
KANIT="$KOK/kanit"
KIMLIK="${KIMLIK:-$(date +%m%d%H%M)}"   # her koşunun deney adına eklenir; eski checkpoint'lerle çakışmaz

# Docker sudo istiyorsa bütün betik sudo ile çalışmalı; yoksa arka plandaki komutlar şifre beklerken takılır.
docker info >/dev/null 2>&1 || { printf '\n❌ Docker’a erişilemiyor. Docker çalışıyorsa: sudo bash deneyler/%s\n' "$(basename "$0")" >&2; exit 1; }
DOCKER=(docker)
dc() { "${DOCKER[@]}" compose "$@"; }
# sudo ile çalıştıysa kanıt dosyalarını kullanıcıya geri ver (git ve düzenleme için)
sahiplik_geri() { [ -n "${SUDO_UID:-}" ] && chown -R "$SUDO_UID:$SUDO_GID" "$KANIT" "$KOK/belgeler" 2>/dev/null || true; }
trap sahiplik_geri EXIT

zaman() { date '+%Y-%m-%d %H:%M:%S'; }
bilgi() { printf '\n[%s] %s\n' "$(zaman)" "$*"; }
dur() { printf '\n❌ %s\n' "$*" >&2; exit 1; }

kit_hazir_mi() {
  for s in bsm461-kafka bsm461-s3 bsm461-araclar bsm461-spark; do
    [ -n "$("${DOCKER[@]}" ps -q -f "name=^/${s}$")" ] || dur "$s çalışmıyor. Önce: docker compose --profile arama up -d"
  done
}

konu_ac() {  # konu bölüm_sayısı
  dc exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$1" --partitions "$2" --replication-factor 1 >/dev/null
}

uc_ofset_toplami() {  # konu → bölüm uç ofsetlerinin toplamı (= konudaki mesaj sayısı)
  dc exec -T kafka /opt/kafka/bin/kafka-get-offsets.sh --bootstrap-server localhost:9092 \
    --topic "$1" --time -1 | awk -F: '{t += $3} END {print t + 0}'
}

uretici() {  # günlük_dosyası uretici.py-argümanları…
  local log=$1; shift
  dc exec -T araclar python araclar/uretici.py --grup "$GRUP" --sablon log --kafka-anahtar ip-yol "$@" \
    >"$log" 2>&1 || { tail -20 "$log"; dur "Üretici hata verdi: $log"; }
  gonderilen=$( (grep -o '✓ toplam [0-9.]* olay' "$log" || true) | tr -dc '0-9')
  [ -n "$gonderilen" ] || dur "Üreticinin toplamı okunamadı: $log"
}

uretici_toplami() {  # günlük_dosyası → "✓ toplam N olay" satırındaki N
  (grep -o '✓ toplam [0-9.]* olay' "$1" || true) | tr -dc '0-9'
}

SPARK_PID=""
akis_baslat() {  # deney konu günlük_dosyası [akis_iskelet.py ek argümanları…]
  local deney=$1 konu=$2 log=$3; shift 3
  dc exec -T spark spark-submit is/akis_iskelet.py --deney "$deney" --konu "$konu" "$@" >"$log" 2>&1 &
  SPARK_PID=$!
  for _ in $(seq 1 240); do
    grep -q "Temiz loglar ve metrikler çalışıyor" "$log" && return 0
    if ! kill -0 "$SPARK_PID" 2>/dev/null; then tail -30 "$log"; dur "Spark akışı başlamadan kapandı: $log"; fi
    sleep 2
  done
  dur "Spark akışı 8 dakikada hazır olmadı: $log"
}

akis_durdur() {  # deney INT|KILL — INT, terminalde Ctrl+C ile aynıdır; KILL çökmeyi taklit eder
  local deney=$1 sinyal=$2
  dc exec -T spark python3 - "$deney" "$sinyal" <<'PY'
import os, signal, sys
deney, ad = sys.argv[1], sys.argv[2]
hedef = b"--deney\0" + deney.encode() + b"\0"
bulunan = []
for pid in filter(str.isdigit, os.listdir("/proc")):
    try:
        komut = open(f"/proc/{pid}/cmdline", "rb").read() + b"\0"
    except OSError:
        continue
    if b"akis_iskelet.py" in komut and hedef in komut:
        bulunan.append(int(pid))
for pid in bulunan:
    try:
        os.kill(pid, getattr(signal, "SIG" + ad))
    except ProcessLookupError:
        pass
print(f"  SIG{ad} → {len(bulunan)} Spark süreci")
PY
  for _ in $(seq 1 60); do
    kill -0 "$SPARK_PID" 2>/dev/null || { wait "$SPARK_PID" 2>/dev/null || true; return 0; }
    sleep 2
  done
  bilgi "Spark 2 dakikada kapanmadı; KILL gönderiliyor."
  akis_durdur "$deney" KILL
}

bekleyeni_isle() {  # deney konu günlük_dosyası [ek argümanlar…] → temiz_tekil, pencere_sayimi
  local deney=$1 konu=$2 log=$3; shift 3
  dc exec -T spark spark-submit is/akis_iskelet.py --deney "$deney" --konu "$konu" --bekleyeni-isle "$@" \
    >"$log" 2>&1 || { tail -30 "$log"; dur "Bekleyen veriyi işleme hata verdi: $log"; }
  local satir
  satir=$(grep -m1 'Temiz tekil olay:' "$log") || dur "Sayım satırı bulunamadı: $log"
  temiz_tekil=$(sed -E 's/.*Temiz tekil olay: ([0-9]+).*/\1/' <<<"$satir")
  pencere_sayimi=$(sed -E 's/.*pencere sayımı: ([0-9]+).*/\1/' <<<"$satir")
}

sonuc_json() {  # spark-submit betiği günlük_dosyası json_dosyası [argümanlar…]
  local betik=$1 log=$2 hedef=$3; shift 3
  dc exec -T spark spark-submit "$betik" "$@" >"$log" 2>&1 || { tail -30 "$log"; dur "$betik hata verdi: $log"; }
  grep -m1 '^SONUC_JSON ' "$log" | sed 's/^SONUC_JSON //' >"$hedef"
  [ -s "$hedef" ] || dur "$betik sonuç yazmadı: $log"
}

sahiplik_duzelt() {  # kapsayıcıların root olarak yazdığı dosyaları kullanıcıya geri ver (Linux)
  dc exec -T spark chown -R "$(id -u):$(id -g)" "$@" 2>/dev/null || true
}
