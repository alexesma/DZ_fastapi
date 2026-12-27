#!/bin/bash
# Восстановление базы DragonZap из копии. Инструкция: RESTORE.md
#   restore.sh list                  какие копии есть
#   restore.sh check  <копия>        проверить, что копия читается (ничего не меняет)
#   restore.sh load   <копия> [имя]  развернуть в отдельную базу (рабочая не меняется)
#   restore.sh switch <имя>          сделать эту базу рабочей, прежняя сохранится
#   restore.sh replace <копия>       удалить рабочую базу и развернуть копию на её место
# <копия> — файл на сервере или имя из облака (db/ДАТА/db-ДАТА.dump.enc).
set -euo pipefail
umask 077
. "$(dirname "$0")/s3_common.sh"
DB_CONTAINER=${DZ_DB_CONTAINER:-dz_db_dev}
APP_CONTAINERS=${DZ_APP_CONTAINERS:-dz_fastapi dz_scheduler}

die() { echo "$*" >&2; exit 1; }
trap 'rm -rf "$ROOT/restore"' EXIT  # скачанные из облака копии на диске не оставляем
in_db() { docker exec -i "$DB_CONTAINER" sh -c "$1"; }
db_name() { in_db 'printf %s "$POSTGRES_DB"' < /dev/null; }
sql() { in_db 'psql -v ON_ERROR_STOP=1 -At -U "$POSTGRES_USER" -d postgres' <<< "$1"; }

fetch() {  # копия -> путь к расшифрованному файлу в $dump
    if [ -f "$1" ]; then dump="$1"; return; fi
    mkdir -p "$ROOT/restore"
    dump="$ROOT/restore/$(basename "${1%.enc}")"
    echo "Скачиваю $1 ..."
    s3 -o "$dump.enc" "$ENDPOINT/$S3_BUCKET/$1"
    openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -pass "file:$ROOT/secret.key" \
        -in "$dump.enc" -out "$dump"
    rm -f "$dump.enc"
}

verify() {
    fetch "$1"
    in_db 'pg_restore -f /dev/null' < "$dump" || die "Копия повреждена: $1"
    echo "Копия читается целиком: $1"
}

free_gb() { in_db 'df -Pk "$PGDATA" | tail -1' < /dev/null | awk '{print int($4/1048576)}'; }

load_into() {  # имя новой базы
    sql "CREATE DATABASE \"$1\"" > /dev/null
    echo "Разворачиваю в базу $1, это надолго ..."
    docker exec -i "$DB_CONTAINER" sh -c \
        "exec pg_restore --no-owner --exit-on-error -U \"\$POSTGRES_USER\" -d \"$1\"" < "$dump"
    echo "Готово: база $1"
}

need_space() {
    local need
    need=$(cat "$ROOT/data/db.size_gb" 2>/dev/null || echo 30)
    [ "$(free_gb)" -gt "$((need + 2))" ] || die "Мало места: нужно около ${need} ГБ, свободно \
$(free_gb) ГБ. Расширьте диск или используйте replace (удаляет рабочую базу)."
}

confirm() {
    echo "$1"
    read -r -p "Для продолжения введите ВОССТАНОВИТЬ: " answer
    [ "$answer" = "ВОССТАНОВИТЬ" ] || die "Отменено."
}

apps() { for name in $APP_CONTAINERS; do docker "$1" "$name" > /dev/null; done; }
disconnect() {
    sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname='$1'" > /dev/null
}

case "${1:-}" in
    list)
        echo "На сервере:"; ls -1t "$ROOT"/data/db-*.dump 2>/dev/null || true
        echo "В облаке:"; { s3_list db/; s3_list weekly/; } | grep dump || true
        ;;
    check)  verify "${2:?укажите копию}" ;;
    load)
        need_space
        verify "${2:?укажите копию}"
        load_into "${3:-dz_restore_$(date +%m%d_%H%M)}"
        ;;
    switch)
        target=${2:?укажите имя развёрнутой базы}
        current=$(db_name)
        [ "$(sql "SELECT 1 FROM pg_database WHERE datname='$target'")" = 1 ] || die "Нет базы $target"
        old="${current}_before_$(date +%m%d_%H%M)"
        confirm "Рабочей станет $target. Нынешняя база сохранится как $old."
        apps stop
        disconnect "$current"; disconnect "$target"
        sql "ALTER DATABASE \"$current\" RENAME TO \"$old\"" > /dev/null
        sql "ALTER DATABASE \"$target\" RENAME TO \"$current\"" > /dev/null
        apps start
        echo "Переключено. Прежняя база: $old"
        ;;
    replace)
        verify "${2:?укажите копию}"  # сначала убеждаемся, что есть из чего восстанавливать
        current=$(db_name)
        confirm "РАБОЧАЯ БАЗА $current БУДЕТ УДАЛЕНА. Всё, что сделано после копии, пропадёт."
        apps stop
        disconnect "$current"
        sql "DROP DATABASE \"$current\"" > /dev/null
        load_into "$current"
        apps start
        echo "Восстановлено. Проверьте сайт."
        ;;
    *) sed -n '2,9p' "$0"; exit 1 ;;
esac
