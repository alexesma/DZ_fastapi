#!/usr/bin/env bash
# Быстрый локальный прогон: временный Postgres в памяти и тесты в 4 потока.
# Аргументы передаются в pytest: scripts/run_tests.sh tests/test_lykmc.py
# PYTEST="путь/к/python -m pytest" заменяет запуск через poetry.
set -euo pipefail
cd "$(dirname "$0")/.."

name=dz_test_pg_ram
port=${DZ_TEST_PG_PORT:-55433}
if ! docker inspect "$name" >/dev/null 2>&1; then
    # Данные в tmpfs, запись на диск отключена: базу не жалко потерять.
    docker run -d --rm --name "$name" \
        -e POSTGRES_USER=admin -e POSTGRES_PASSWORD=testpass -e POSTGRES_DB=dz_test \
        --tmpfs /var/lib/postgresql/data -p "127.0.0.1:${port}:5432" postgres:13.10 \
        -c fsync=off -c synchronous_commit=off -c full_page_writes=off \
        -c max_connections=300 -c max_locks_per_transaction=256 \
        -c wal_level=minimal -c max_wal_senders=0 \
        -c min_wal_size=32MB -c max_wal_size=256MB >/dev/null
fi
until docker exec "$name" pg_isready -q -h 127.0.0.1 -U admin -d dz_test; do sleep 1; done

export TEST_DATABASE_URL="postgresql+asyncpg://admin:testpass@127.0.0.1:${port}/dz_test"
[ $# -gt 0 ] || set -- tests
exec ${PYTEST:-poetry run pytest} -n 4 --dist loadscope "$@"
