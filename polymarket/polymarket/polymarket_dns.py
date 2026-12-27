"""
polymarket_dns.py — Bypass ISP DNS-blocking of Polymarket.

Some ISPs (e.g. Excitel/India, where Polymarket is geo-banned) DNS-hijack
*.polymarket.com to a block page (resolves to domain.block.<isp> → connection
fails, HTTP 000). The real Cloudflare-fronted IPs are reachable; only DNS is
poisoned.

Fix: resolve Polymarket hostnames via Cloudflare DoH (https://1.1.1.1/dns-query,
reached by IP literal so it needs no DNS itself), cache with TTL, and
monkeypatch socket.getaddrinfo to return those IPs for *.polymarket.com. TLS SNI
+ cert validation still use the real hostname, so HTTPS stays valid.

Usage: `import polymarket_dns; polymarket_dns.install()` early (feed does it).
"""

from __future__ import annotations

import json
import logging
import socket
import time
import urllib.request

log = logging.getLogger("binary_dns")

DOH_IP = "1.1.1.1"                 # Cloudflare DoH, reached by IP (no DNS needed)
BLOCKED_SUFFIX = "polymarket.com"
TTL = 300
_CACHE: dict[str, tuple[float, list[str]]] = {}
_ORIG_GETADDRINFO = None


def _doh_resolve(host: str) -> list[str]:
    """Resolve host A records via Cloudflare DoH JSON API (IP-literal endpoint)."""
    url = f"https://{DOH_IP}/dns-query?name={host}&type=A"
    req = urllib.request.Request(url, headers={"accept": "application/dns-json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            data = json.loads(r.read())
        ips = [a["data"] for a in data.get("Answer", [])
               if a.get("type") == 1]          # type 1 = A record
        return ips
    except Exception as e:
        log.warning("DoH resolve %s failed: %s", host, e)
        return []


def _resolve_cached(host: str) -> list[str]:
    now = time.time()
    hit = _CACHE.get(host)
    if hit and (now - hit[0]) < TTL and hit[1]:
        return hit[1]
    ips = _doh_resolve(host)
    if ips:
        _CACHE[host] = (now, ips)
        return ips
    return hit[1] if hit else []               # serve stale on failure


def _patched_getaddrinfo(host, port, *args, **kwargs):
    if host and host.endswith(BLOCKED_SUFFIX):
        ips = _resolve_cached(host)
        if ips:
            # build getaddrinfo-shaped tuples for each resolved IP
            res = []
            for ip in ips:
                res.append((socket.AF_INET, socket.SOCK_STREAM,
                            socket.IPPROTO_TCP, "", (ip, port)))
            if res:
                return res
    return _ORIG_GETADDRINFO(host, port, *args, **kwargs)


def install() -> bool:
    """Patch socket.getaddrinfo for *.polymarket.com. Idempotent. Returns True
    if Polymarket is reachable via DoH (resolves to real, non-block IPs)."""
    global _ORIG_GETADDRINFO
    if _ORIG_GETADDRINFO is None:
        _ORIG_GETADDRINFO = socket.getaddrinfo
        socket.getaddrinfo = _patched_getaddrinfo
        log.info("DoH DNS bypass installed for *.%s", BLOCKED_SUFFIX)
    ips = _resolve_cached("gamma-api.polymarket.com")
    # block pages resolve to private/ISP ranges; real PM is Cloudflare (104.x/172.x)
    return bool(ips) and not any(ip.startswith(("139.", "10.", "192.168."))
                                 for ip in ips)


def main():
    logging.basicConfig(level=logging.INFO)
    print("installed, PM reachable:", install())
    for h in ("gamma-api.polymarket.com", "clob.polymarket.com",
              "data-api.polymarket.com"):
        print(f"  {h} -> {_resolve_cached(h)}")


if __name__ == "__main__":
    main()
