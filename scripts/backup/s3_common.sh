# Общие настройки доступа к Yandex Object Storage. Подключается из других скриптов.
ROOT=${DZ_BACKUP_ROOT:-/root/dz_backup}
ENDPOINT=${S3_ENDPOINT:-https://storage.yandexcloud.net}
if [ -f "$ROOT/s3.env" ]; then . "$ROOT/s3.env"; fi

s3() {  # ключи идут через stdin, чтобы не попасть в список процессов
    printf 'user = "%s:%s"\n' "$S3_KEY_ID" "$S3_SECRET" | curl -sS --fail --retry 3 -K - \
        --aws-sigv4 "aws:amz:ru-central1:s3" -H "x-amz-content-sha256: UNSIGNED-PAYLOAD" "$@"
}

s3_list() {  # имена файлов в бакете по началу пути
    s3 "$ENDPOINT/$S3_BUCKET?list-type=2&prefix=$1" \
        | grep -o '<Key>[^<]*</Key>' | sed -e 's/<Key>//' -e 's/<\/Key>//'
}
