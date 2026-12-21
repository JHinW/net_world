"""Send HTTP over tailcat through an existing local net_world gateway.

Start net_world with --gateway-listen=127.0.0.1:19200,
--gateway-peers=demo=<tc-address> and --gateway-ports=<remote-http-port>.
Set TAILCAT_GATEWAY_TOKEN for the gateway and this client (32+ characters).
The remote node must explicitly expose its loopback HTTP service port.

Example (no real credentials or addresses):
  python demo/tc_http.py --tc-address <tc-address> --port 8080 --path /health
  python demo/tc_http.py --tc-address <tc-address> --port 8080 \
      --method POST --data '{"message":"hello"}' --content-type application/json

This is HTTP, not the web-chat JSONL protocol. A tc address is a capability;
keep it private. The address must already be in the gateway peer registry.
Python uses only its standard library; it does not implement tailcat itself.
"""
from __future__ import annotations

import argparse
import http.client
import ipaddress
import os
import sys
from urllib.parse import urlsplit


def local_gateway(value: str) -> tuple[str, int]:
    url = urlsplit(value)
    if (url.scheme != 'http' or not url.hostname or url.username is not None
            or url.password is not None or url.path not in ('', '/')
            or url.query or url.fragment):
        raise ValueError('gateway must be an HTTP loopback URL without credentials or path')
    try:
        host = str(ipaddress.ip_address(url.hostname))
        if not ipaddress.ip_address(host).is_loopback:
            raise ValueError('gateway must use a loopback IP (for example 127.0.0.1)')
        port = url.port or 19200
    except ValueError:
        raise ValueError('gateway must use a valid loopback IP and port') from None
    return host, port


def request_http(*, tc_address: str, port: int, path: str, gateway: str,
                 token: str, method: str = 'GET', data: bytes | None = None,
                 content_type: str = 'application/octet-stream', timeout: float = 30,
                 max_bytes: int = 8 * 1024 * 1024) -> tuple[int, str, bytes]:
    """One request, no redirects or automatic retries; bounded response body."""
    if (not tc_address.startswith('tc') or len(tc_address) > 8192
            or any(c in tc_address for c in '/:@?#\\, \t\r\n')):
        raise ValueError('provide one tc address, without a URL scheme or port')
    if not 1 <= port <= 65535:
        raise ValueError('remote port must be 1-65535')
    if not path.startswith('/') or path.startswith('//') or '#' in path or any(ord(c) < 32 for c in path):
        raise ValueError('path must start with /, without a fragment or control characters')
    if not method.isascii() or not method.isalpha():
        raise ValueError('invalid HTTP method')
    if len(token) < 32 or any(c in token for c in '\r\n'):
        raise ValueError('set an independent TAILCAT_GATEWAY_TOKEN of at least 32 characters')
    if timeout <= 0 or max_bytes <= 0:
        raise ValueError('timeout and response limit must be positive')
    host, gateway_port = local_gateway(gateway)
    authority = f'{tc_address}:{port}'
    conn = http.client.HTTPConnection(host, gateway_port, timeout=timeout)
    try:
        # Explicit absolute-form proxy request: never resolve tc through DNS.
        # The gateway removes Proxy-Authorization before forwarding upstream.
        conn.request(method.upper(), f'http://{authority}{path}', body=data,
                     headers={'Host': authority, 'Proxy-Authorization': f'Bearer {token}',
                              'Content-Type': content_type, 'Connection': 'close'})
        response = conn.getresponse()
        body = response.read(max_bytes + 1)
        if len(body) > max_bytes:
            raise ValueError('response exceeds --max-bytes limit')
        return response.status, response.reason, body
    finally:
        conn.close()


def main() -> int:
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument('--tc-address', required=True, help='one registered tc capability address')
    parser.add_argument('--port', type=int, required=True, help='remote HTTP service port')
    parser.add_argument('--path', default='/')
    parser.add_argument('--gateway', default='http://127.0.0.1:19200')
    parser.add_argument('--method', default='GET')
    parser.add_argument('--data', help='UTF-8 request body; do not put secrets in command arguments')
    parser.add_argument('--content-type', default='application/json')
    parser.add_argument('--timeout', type=float, default=30)
    parser.add_argument('--max-bytes', type=int, default=8 * 1024 * 1024)
    args = parser.parse_args()
    try:
        status, reason, body = request_http(
            tc_address=args.tc_address, port=args.port, path=args.path, gateway=args.gateway,
            token=os.environ.get('TAILCAT_GATEWAY_TOKEN', ''), method=args.method,
            data=args.data.encode('utf-8') if args.data is not None else None,
            content_type=args.content_type, timeout=args.timeout, max_bytes=args.max_bytes)
        print(f'HTTP {status} {reason}')
        text = body.decode('utf-8', errors='replace')
        # Avoid echoing capability addresses/credentials from an error response.
        text = text.replace(args.tc_address, '[tc-address]').replace(
            os.environ.get('TAILCAT_GATEWAY_TOKEN', '') or '\x00', '[gateway-token]')
        print(text)
        return 0 if 200 <= status < 300 else 1
    except ValueError as exc:
        print(f'Invalid input: {exc}', file=sys.stderr)
    except (OSError, http.client.HTTPException, UnicodeError):
        print('HTTP request failed; check the local gateway, peer/port allowlist and remote service.', file=sys.stderr)
    return 2


if __name__ == '__main__':
    raise SystemExit(main())
