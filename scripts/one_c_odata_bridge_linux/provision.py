#!/usr/bin/env python3
"""Install the bridge credentials through SSH stdin, without echoing passwords."""

import getpass
import json
import subprocess

REMOTE_SETUP = r'''
import json, os, subprocess, sys, tempfile
from pathlib import Path

credentials = json.load(sys.stdin)
secret = subprocess.check_output([
    "docker", "exec", "dz_fastapi", "python", "-c",
    "import os; print(os.environ.get('ONE_C_ODATA_BRIDGE_TOKEN', ''))",
], text=True).strip()
if len(secret) < 32:
    raise SystemExit("OData bridge token is unavailable on the server")
credentials["bridge_token"] = secret
path = Path("/root/DZ_fastapi/var/one_c_odata_bridge/credentials.json")
path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
os.chmod(path.parent, 0o700)
with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as out:
    json.dump(credentials, out, ensure_ascii=False)
    out.flush()
    os.fchmod(out.fileno(), 0o600)
    temporary = out.name
os.replace(temporary, path)
print("Учётные данные сохранены на сервере.")
'''


def require_secret(prompt):
    value = getpass.getpass(prompt)
    if not value or any(char in value for char in "\r\n\0"):
        raise SystemExit("Введите непустое значение без перевода строки.")
    return value


def main():
    import shlex

    username = input("Логин VPN Рарус [1R104480U1]: ").strip() or "1R104480U1"
    if any(char in username for char in "\r\n\0"):
        raise SystemExit("Недопустимый логин VPN")
    credentials = {
        "vpn_username": username,
        "vpn_password": require_secret("Пароль VPN Рарус: "),
        "vpn_psk": require_secret("Общий ключ VPN (Shared Secret): "),
        "odata_password": require_secret("Пароль 1С dz_integration: "),
    }
    subprocess.run([
        "ssh", "-o", "StrictHostKeyChecking=yes", "root@dragonzap.online",
        "python3 -c " + shlex.quote(REMOTE_SETUP),
    ], input=json.dumps(credentials, ensure_ascii=False), text=True, check=True)


if __name__ == "__main__":
    main()
