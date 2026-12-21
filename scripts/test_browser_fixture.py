"""Disposable browser integration fixture: fake model, real loopback JSONL.

No production configuration, Feishu messages or native-model calls are made.
Test credential: FAKE-browser-integration-only (not a production secret).
"""
from __future__ import annotations

import argparse
from pathlib import Path
import sys
import tempfile
import threading
import time
from types import SimpleNamespace


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lark-root', type=Path, required=True)
    parser.add_argument('--port', type=int, default=19110)
    args = parser.parse_args()
    if not (args.lark_root / 'bot' / 'web_chat.py').is_file():
        parser.error('--lark-root must contain bot/web_chat.py')
    sys.path.insert(0, str(args.lark_root))
    from bot.web_chat import WebChatServer
    from providers.base import ProviderResult, TurnCancelled

    class FakeProvider:
        name = 'fixture-only'
        model = 'fake-stream'

        def __init__(self):
            self.cancelled = set()
            self.lock = threading.Lock()

        def generate(self, req, on_step=None):
            text = '这是隔离测试回答。中文流式输出与工具事件已通过真实网络传输。'
            if on_step:
                on_step({'event': 'tool_start', 'tool_name': 'fixture_echo'})
                on_step({'event': 'tool_end', 'tool_name': 'fixture_echo', 'ok': True})
            for char in text:
                with self.lock:
                    if req.turn_id in self.cancelled:
                        raise TurnCancelled('fixture cancelled')
                if on_step:
                    on_step({'event': 'model_output', 'text_delta': char})
                time.sleep(0.18)
            return ProviderResult(text=text, provider=self.name, model=self.model, ok=True, elapsed=6.0)

        def abort_turn(self, session_key, turn_id):
            with self.lock:
                self.cancelled.add(turn_id)

        def close_session(self, session_key):
            pass

    profile = SimpleNamespace(user_open_id='fixture-user', roles=('chat',), is_admin=False, allow_chat=True,
                              allow_work=False, allow_internal=False,
                              allow_stock_sync=False, allow_scheduler=False)
    with tempfile.TemporaryDirectory(prefix='net-world-web-fixture-') as temp:
        server = WebChatServer(provider=FakeProvider(), profile_resolver=lambda _: profile,
                               user_id='fixture-user', token='FAKE-browser-integration-only',
                               db_path=Path(temp) / 'chat.sqlite', port=args.port, node_id='isolated-test')
        server.start()
        print(f'FAKE MODEL fixture ready on 127.0.0.1:{server.bound_port}', flush=True)
        try:
            threading.Event().wait(15 * 60)
        except KeyboardInterrupt:
            pass
        finally:
            server.stop()


if __name__ == '__main__':
    main()
