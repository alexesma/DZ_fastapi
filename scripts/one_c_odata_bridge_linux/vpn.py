"""Supervise L2TP/IPsec and the OData worker inside its own Docker network."""

import ipaddress
import json
import logging
import os
import signal
import socket
import subprocess
import time
from pathlib import Path
from urllib.error import HTTPError, URLError

from bridge import AuthenticationError, Bridge

TARGET = "172.22.37.40"
HOST = "rca.1c-hosting.com"
# The Rarus IKE responder advertises this private identity behind its public NAT.
GATEWAYS = {"94.79.29.241": "10.65.5.11"}
SECRET_PATH = Path("/credentials/credentials.json")
STATE = Path("/state")
RUN = Path("/run/rarus")
LOG = logging.getLogger("one-c-vpn")


def run(*command, timeout=30, check=True, **kwargs):
    return subprocess.run(command, timeout=timeout, check=check, **kwargs)


def vpn_ready():
    result = run("ip", "-j", "route", "get", TARGET, timeout=5, check=False,
                 capture_output=True, text=True)
    if result.returncode:
        return False
    try:
        routes = json.loads(result.stdout)
    except ValueError:
        return False
    return bool(routes and routes[0].get("dev") == "ppp0")


def credentials():
    result = json.loads(SECRET_PATH.read_text())
    for key in ("vpn_username", "vpn_password", "vpn_psk", "odata_password", "bridge_token"):
        value = result.get(key)
        if not isinstance(value, str) or not value or any(char in value for char in "\r\n\0"):
            raise ValueError(f"Invalid or missing credential: {key}")
    if len(result["bridge_token"]) < 32:
        raise ValueError("Invalid bridge token")
    return result


def quoted(value):
    return '"' + value.replace("\\", "\\\\").replace('"', '\\"') + '"'


def write_secret(path, content):
    path.write_text(content)
    path.chmod(0o600)


def configure(secret):
    RUN.mkdir(mode=0o700, exist_ok=True)
    Path("/run/xl2tpd").mkdir(exist_ok=True)
    Path("/etc/ppp/ip-up.d").mkdir(exist_ok=True)
    addresses = socket.getaddrinfo(HOST, None, family=socket.AF_INET, type=socket.SOCK_DGRAM)
    resolved = {str(ipaddress.IPv4Address(address[4][0])) for address in addresses}
    remote = next((address for address in GATEWAYS if address in resolved), None)
    if remote is None:
        raise ValueError("Rarus DNS no longer includes the verified IKE gateway")
    peer_id = GATEWAYS[remote]
    ipsec_conf = f"""config setup
    uniqueids=no
conn rarus
    keyexchange=ikev1
    authby=psk
    type=transport
    left=%defaultroute
    leftprotoport=17/1701
    right={remote}
    rightid={peer_id}
    rightprotoport=17/1701
    ike=aes256-sha256-modp2048,aes256-sha1-modp2048,aes128-sha1-modp2048,aes256-sha1-modp1536,aes128-sha1-modp1536,aes256-sha1-modp1024,aes128-sha1-modp1024,3des-sha1-modp2048,3des-sha1-modp1024!
    esp=aes256-sha256,aes256-sha1,aes128-sha1,3des-sha1!
    forceencaps=yes
    dpdaction=clear
    dpddelay=30s
    dpdtimeout=90s
    auto=add
"""
    Path("/etc/ipsec.conf").write_text(ipsec_conf)
    # The PSK and PPP password live only in the container's temporary /run.
    write_secret(RUN / "ipsec.secrets", f'%any {peer_id} : PSK {quoted(secret["vpn_psk"])}\n')
    path = Path("/etc/ipsec.secrets")
    path.unlink(missing_ok=True)
    path.symlink_to(RUN / "ipsec.secrets")
    ppp_options = f"""noauth
name {quoted(secret['vpn_username'])}
password {quoted(secret['vpn_password'])}
refuse-eap
refuse-pap
nodefaultroute
noreplacedefaultroute
noipdefault
ipcp-accept-local
ipcp-accept-remote
lcp-echo-interval 20
lcp-echo-failure 3
mtu 1280
mru 1280
unit 0
maxfail 1
hide-password
"""
    write_secret(RUN / "ppp-options", ppp_options)
    Path("/etc/xl2tpd/xl2tpd.conf").write_text(f"""[global]
port = 1701
[lac rarus]
lns = {remote}
pppoptfile = {RUN / 'ppp-options'}
redial = no
length bit = yes
""")
    ip_up = Path("/etc/ppp/ip-up.d/99-rarus-route")
    ip_up.write_text(
        f'#!/bin/sh\n[ "$1" = ppp0 ] || exit 0\nip route replace {TARGET}/32 dev "$1"\n'
    )
    ip_up.chmod(0o755)
    # The namespace has its own firewall. OData cannot fall back to the public
    # interface if PPP disconnects; plain L2TP is also blocked.
    run("iptables", "-I", "OUTPUT", "-d", TARGET, "!", "-o", "ppp0", "-j", "REJECT")
    run("iptables", "-I", "OUTPUT", "-p", "udp", "--dport", "1701", "-m", "policy",
        "--dir", "out", "--pol", "none", "-j", "REJECT")


def connect():
    if vpn_ready():
        return True
    run("xl2tpd-control", "disconnect-lac", "rarus", check=False, timeout=10,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        run("ipsec", "up", "rarus", timeout=60)
        status = run("ipsec", "status", "rarus", capture_output=True, text=True, timeout=5)
        if "ESTABLISHED" not in status.stdout or "INSTALLED" not in status.stdout:
            LOG.warning("IPsec did not establish a transport security association")
            return False
        run("xl2tpd-control", "connect-lac", "rarus", timeout=10)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        LOG.warning("VPN negotiation failed; next connection attempt is delayed")
        return False
    for _ in range(30):
        if vpn_ready():
            LOG.info("Rarus PPP route established")
            return True
        time.sleep(2)
    return False


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    os.umask(0o077)
    secret = credentials()
    modified = SECRET_PATH.stat().st_mtime_ns
    configure(secret)
    ipsec = subprocess.Popen(["ipsec", "start", "--nofork"])
    l2tp = subprocess.Popen(["xl2tpd", "-D"])
    try:
        worker = Bridge(secret, STATE, vpn_ready)
        time.sleep(4)
        while True:
            if ipsec.poll() is not None or l2tp.poll() is not None:
                raise RuntimeError("VPN process terminated")
            if SECRET_PATH.stat().st_mtime_ns != modified:
                LOG.info("Credentials updated; restarting isolated bridge")
                return
            if not connect():
                # Avoid repeated VPN-password attempts when credentials are wrong.
                time.sleep(300)
                continue
            started = time.monotonic()
            try:
                worker.cycle(started + 52)
                # Documents waiting for a UNF number are picked up every few seconds.
                while True:
                    worker.write_documents()
                    worker.revise_documents()
                    if time.monotonic() - started >= 60 or not vpn_ready():
                        break
                    time.sleep(10)
            except AuthenticationError as exc:
                LOG.error("%s; authorization paused until credentials are changed", exc)
                # A password error must not extend an existing 1C lockout.
                while SECRET_PATH.stat().st_mtime_ns == modified:
                    time.sleep(30)
                return
            except (HTTPError, URLError, TimeoutError, ConnectionError,
                    ValueError, KeyError) as exc:
                LOG.warning("Cycle deferred: %s %s", type(exc).__name__, getattr(exc, "code", ""))
            time.sleep(max(1, 60 - (time.monotonic() - started)))
    finally:
        for process in (l2tp, ipsec):
            if process.poll() is None:
                process.terminate()
        for process in (l2tp, ipsec):
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()


def stop(_signum, _frame):
    raise SystemExit(0)


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, stop)
    main()
