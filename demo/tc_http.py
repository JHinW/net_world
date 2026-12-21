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

与常规直接 HTTP 请求的区别：
  常规：Python -> 域名/IP 的 HTTP 服务（域名通常需要 DNS 解析）。
    conn = http.client.HTTPConnection('example.com', 8080)
    conn.request('GET', '/health')
  本例：Python -> 本机 net_world 网关 -> tailcat 隧道 -> 远端 HTTP 服务。
    conn = http.client.HTTPConnection('127.0.0.1', 19200)
    conn.request('GET', 'http://<tc-address>:8080/health',
                 headers={'Proxy-Authorization': 'Bearer <gateway-token>'})

  1. TCP 连接目标是本机网关，不是 tc 地址；tc 是隧道能力地址，不是 DNS 域名。
  2. 发给代理的请求目标是完整 URL（absolute-form），而非直接请求常用的 /path。
  3. Proxy-Authorization 只认证本机网关，由网关移除后再转发；它不是远端
     业务 API 的 Authorization。远端服务若有业务鉴权，仍需单独提供相应凭证。
  4. 目标 tc 地址和端口需在网关允许列表中，远端节点也需显式暴露该端口。
  5. GET/POST、路径、正文、状态码等仍是标准 HTTP，远端 HTTP API 无需因此改写。
     本例仅支持 HTTP；HTTPS 需要另行实现 CONNECT 后的 TLS 握手和证书验证。

“不重试、不跟随重定向、响应大小限制”是本示例的实现选择，不是 tc 协议要求。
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
    # 与直连不同：这里只连接本机网关，不能把 tc_address 当作 DNS 主机连接。
    conn = http.client.HTTPConnection(host, gateway_port, timeout=timeout)
    try:
        # 与 conn.request('GET', '/health') 不同：HTTP 代理需要完整目标 URL。
        # Proxy-Authorization 只发给网关，网关会移除它，不替代远端业务鉴权。
        # Explicit absolute-form proxy request: never resolve tc through DNS.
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
