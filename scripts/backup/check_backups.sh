#!/bin/bash
# Контроль копий. Из cron каждое утро:
#   0 5 * * * /root/dz_backup/check_backups.sh >> /root/dz_backup/backup.log 2>&1
# Сообщает администраторам, если копии не снимаются или не уходят в облако;
# по понедельникам скачивает копию из облака и проверяет, что она читается.
set -uo pipefail
umask 077
HERE="$(dirname "$0")"
. "$HERE/s3_common.sh"
APP=${DZ_APP_CONTAINER:-dz_fastapi}

notify() {  # заголовок, текст, уровень
    echo "$(date -Is) $1: $2"
    docker exec -i -e TITLE="$1" -e TEXT="$2" -e LEVEL="$3" "$APP" python - <<'PY' || true
import asyncio
import os
from dz_fastapi.main import app
from dz_fastapi.core.db import get_async_session
from dz_fastapi.services.notifications import create_admin_notifications

async def main():
    async with get_async_session()() as session:
        await create_admin_notifications(
            session, title=os.environ["TITLE"], message=os.environ["TEXT"],
            level=os.environ["LEVEL"],
        )

asyncio.run(main())
PY
}

recent() { [ -n "$(find "$1" -mmin -1560 2>/dev/null)" ]; }  # младше 26 часов

problems=""
last=$(ls -1t "$ROOT"/data/db-*.dump 2>/dev/null | head -1)
# Отправленная в облако копия на сервере не остаётся, это тоже снятая копия.
{ [ -n "$last" ] && recent "$last"; } || recent "$ROOT/offsite.last" || problems+="Копия базы не снималась больше суток. "
recent "$ROOT/offsite.last" || problems+="Копия не уходила в облако больше суток. "
used=$(df --output=pcent "$ROOT" 2>/dev/null | tail -1 | tr -dc 0-9)
[ "${used:-0}" -lt 90 ] || problems+="Диск сервера заполнен на ${used}%. "

if [ -z "$problems" ] && [ "$(date +%u)" = 1 ]; then
    key=$(cat "$ROOT/offsite.last")
    if "$HERE/restore.sh" check "$key"; then
        notify "Резервные копии в порядке" "Копия из облака проверена: $key" "info"
    else
        problems="Копия из облака не читается: $key. "
    fi
    rm -rf "$ROOT/restore"
fi

[ -z "$problems" ] || notify "Проблема с резервными копиями" "$problems" "error"
