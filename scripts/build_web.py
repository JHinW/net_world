"""Build a local-only static browser client: python scripts/build_web.py --serve."""
from __future__ import annotations

import argparse
import gzip
import json
import os
from pathlib import Path
import shutil
import subprocess
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer

ROOT = Path(__file__).resolve().parents[1]


def build() -> Path:
    dist = ROOT / 'web' / 'dist'
    dist.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, 'GOOS': 'js', 'GOARCH': 'wasm', 'CGO_ENABLED': '0'}
    subprocess.run(['go', 'build', '-tags=ts_omit_ssh', '-trimpath', '-ldflags=-s -w',
                    '-o', str(dist / 'main.wasm'), './web'], cwd=ROOT, env=env, check=True)
    goroot = subprocess.check_output(['go', 'env', 'GOROOT'], cwd=ROOT, text=True).strip()
    shutil.copyfile(Path(goroot) / 'lib' / 'wasm' / 'wasm_exec.js', dist / 'wasm_exec.js')
    for name in ('index.html', 'app.js', 'styles.css', 'transport.js'):
        shutil.copyfile(ROOT / 'web' / name, dist / name)
    with open(dist / 'main.wasm', 'rb') as source, gzip.open(dist / 'main.wasm.gz', 'wb', compresslevel=9) as target:
        shutil.copyfileobj(source, target)
    print(json.dumps({'dist': str(dist), 'wasm_bytes': (dist / 'main.wasm').stat().st_size,
                      'gzip_bytes': (dist / 'main.wasm.gz').stat().st_size}, ensure_ascii=False))
    return dist


def serve(dist: Path, host: str, port: int) -> None:
    class Handler(SimpleHTTPRequestHandler):
        extensions_map = {**SimpleHTTPRequestHandler.extensions_map, '.wasm': 'application/wasm',
                          '.js': 'text/javascript', '.css': 'text/css'}

        def __init__(self, *args, **kwargs):
            super().__init__(*args, directory=str(dist), **kwargs)

        def send_head(self):
            if self.path.split('?', 1)[0] == '/main.wasm' and 'gzip' in self.headers.get('Accept-Encoding', ''):
                path = dist / 'main.wasm.gz'
                source = path.open('rb')
                self.send_response(200)
                self.send_header('Content-Type', 'application/wasm')
                self.send_header('Content-Encoding', 'gzip')
                self.send_header('Vary', 'Accept-Encoding')
                self.send_header('Content-Length', str(path.stat().st_size))
                self.send_header('Cache-Control', 'no-cache')
                self.end_headers()
                return source
            return super().send_head()

    server = ThreadingHTTPServer((host, port), Handler)
    print(f'Local static page: http://{host}:{server.server_port}/', flush=True)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--serve', action='store_true')
    parser.add_argument('--no-build', action='store_true', help='serve an existing build')
    parser.add_argument('--listen', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8080)
    args = parser.parse_args()
    dist = ROOT / 'web' / 'dist' if args.no_build else build()
    if args.serve:
        if not (dist / 'index.html').is_file():
            parser.error('no built page; omit --no-build')
        serve(dist, args.listen, args.port)
