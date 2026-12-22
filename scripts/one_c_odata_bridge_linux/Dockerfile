FROM ubuntu:24.04
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    python3 ca-certificates strongswan-starter strongswan-charon libstrongswan-standard-plugins xl2tpd ppp iproute2 iptables kmod \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY bridge.py vpn.py /app/
CMD ["python3", "-u", "/app/vpn.py"]
