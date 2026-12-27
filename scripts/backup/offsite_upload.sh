#!/bin/bash
# Отправка зашифрованных копий в Yandex Object Storage. Вызывается из nightly_backup.sh.
# Ключи: /root/dz_backup/s3.env (S3_BUCKET, S3_KEY_ID, S3_SECRET). Пока пусто — ничего не делает.
# Пароль шифрования: /root/dz_backup/secret.key — его копия должна лежать НЕ на этом сервере.
# Расшифровать:  openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -pass file:secret.key \
#                  -in db-ДАТА.dump.enc -out db-ДАТА.dump
# Файлы писем:   cat uploads.tar.enc.* | openssl enc -d ... | tar -x
# Старые копии удаляет правило жизненного цикла бакета.
set -euo pipefail
umask 077

ROOT=${DZ_BACKUP_ROOT:-/root/dz_backup}
UPLOADS=${DZ_UPLOADS:-/var/lib/docker/volumes/dev_inbox_uploads_data/_data}
[ -f "$ROOT/s3.env" ] || exit 0
. "$ROOT/s3.env"
[ -n "${S3_BUCKET:-}" ] && [ -n "${S3_KEY_ID:-}" ] && [ -n "${S3_SECRET:-}" ] || exit 0
ENDPOINT=${S3_ENDPOINT:-https://storage.yandexcloud.net}

put() {  # файл, имя в бакете; ключи идут через stdin, чтобы не попасть в список процессов
    printf 'user = "%s:%s"\n' "$S3_KEY_ID" "$S3_SECRET" | curl -sS --fail --retry 3 -K - \
        --aws-sigv4 "aws:amz:ru-central1:s3" -H "x-amz-content-sha256: UNSIGNED-PAYLOAD" \
        -T "$1" "$ENDPOINT/$S3_BUCKET/$2" > /dev/null
}

encrypt() {
    openssl enc -aes-256-cbc -pbkdf2 -iter 200000 -salt -pass "file:$ROOT/secret.key"
}

tmp="$ROOT/offsite.tmp"

if [ "${1:-}" = "--put" ]; then  # одна часть архива из stdin
    cat > "$tmp/part"
    put "$tmp/part" "$2"
    rm -f "$tmp/part"
    exit 0
fi

rm -rf "$tmp" && mkdir -p "$tmp"
trap 'rm -rf "$tmp"' EXIT

dump=$(ls -1t "$ROOT"/data/db-*.dump | head -1)
for file in "$dump" "$ROOT/data/config.tar.gz"; do
    encrypt < "$file" > "$tmp/file.enc"
    put "$tmp/file.enc" "db/$(date +%F)/$(basename "$file").enc"
    rm -f "$tmp/file.enc"
done

# Файлы писем большие: раз в неделю (и в первый раз), частями по 1 ГБ без общего архива на диске.
if [ "$(date +%u)" = 7 ] || [ ! -f "$ROOT/uploads.sent" ]; then
    export SELF="$0" PREFIX="uploads/$(date +%F)"
    tar -C "$UPLOADS" --warning=no-file-changed -cf - . | encrypt \
        | split -b 1G --filter='"$SELF" --put "$PREFIX/$FILE"' - uploads.tar.enc.
    date -Is > "$ROOT/uploads.sent"
fi
echo "$(date -Is) отправлено в облако"
