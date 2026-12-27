#!/bin/bash
# Ночная копия базы и настроек DragonZap. Запускается на сервере из cron:
#   30 23 * * * /root/dz_backup/nightly_backup.sh >> /root/dz_backup/backup.log 2>&1
# Восстановление: docker exec -i dz_db_dev pg_restore -U <user> -d <пустая база> < db-ДАТА.dump
# Копию вне сервера делает offsite_upload.sh, если заполнен s3.env.
set -euo pipefail
umask 077

ROOT=/root/dz_backup
DATA="$ROOT/data"
KEEP=2
MIN_FREE_GB=7
mkdir -p "$DATA"

exec 9>"$ROOT/lock"
flock -n 9 || { echo "$(date -Is) уже выполняется"; exit 0; }

notify_admins() {
    docker exec -i -e TITLE="$1" dz_fastapi python - <<'PY' || true
import asyncio
import os
from dz_fastapi.main import app
from dz_fastapi.core.db import get_async_session
from dz_fastapi.services.notifications import create_admin_notifications

async def main():
    async with get_async_session()() as session:
        await create_admin_notifications(
            session, title=os.environ["TITLE"],
            message="Смотрите /root/dz_backup/backup.log на сервере.", level="error",
        )

asyncio.run(main())
PY
}

notify_failure() {
    echo "$(date -Is) ОШИБКА: копия не снята"
    rm -f "$DATA"/*.part
    notify_admins "Не снята резервная копия базы"
}
trap notify_failure ERR

# Освобождаем место заранее: оставляем на одну копию меньше, чем храним.
{ ls -1t "$DATA"/db-*.dump 2>/dev/null || true; } | tail -n +"$KEEP" | xargs -r rm -f
free_gb=$(df --output=avail -BG "$DATA" | tail -1 | tr -dc 0-9)
if [ "$free_gb" -lt "$MIN_FREE_GB" ]; then
    echo "$(date -Is) мало места: ${free_gb} ГБ"
    false
fi

stamp=$(date +%F)
dump="$DATA/db-$stamp.dump"
echo "$(date -Is) начало, свободно ${free_gb} ГБ"
docker exec dz_db_dev sh -c \
    'exec nice -n 10 pg_dump -U "$POSTGRES_USER" -d "$POSTGRES_DB" -Fc -Z 6' > "$dump.part"
docker exec -i dz_db_dev pg_restore -l < "$dump.part" > /dev/null
mv "$dump.part" "$dump"
# Сколько места понадобится для восстановления.
docker exec dz_db_dev sh -c 'psql -At -U "$POSTGRES_USER" -d "$POSTGRES_DB" \
    -c "SELECT ceil(pg_database_size(current_database())/1073741824.0)"' > "$DATA/db.size_gb"

# Настройки и доступы, без которых копия базы бесполезна на новом сервере.
tar -czf "$DATA/config.tar.gz.part" -C /root/DZ_fastapi infra var/one_c_odata_bridge_service
mv "$DATA/config.tar.gz.part" "$DATA/config.tar.gz"
echo "$(date -Is) готово: $(du -h "$dump" | cut -f1)"

if "$ROOT/offsite_upload.sh"; then
    # Диск небольшой: дошедшую до облака копию на сервере не держим.
    # offsite.last обновляется только после сверки размера в хранилище.
    if [ "$ROOT/offsite.last" -nt "$dump" ] && grep -q "/$(basename "$dump").enc\$" "$ROOT/offsite.last"; then
        rm -f "$dump" "$DATA/config.tar.gz"
        echo "$(date -Is) копия на сервере удалена, она в облаке"
    fi
else
    echo "$(date -Is) ОШИБКА: копия не отправлена в облако"
    notify_admins "Резервная копия не отправлена в облако"
fi
