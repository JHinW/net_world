"""Optional real-model smoke test for the isolated web-chat/native adapter.

Reads existing model credentials, uses temporary SQLite/log files and a test-only
chat identity. Does not start Feishu, modify configuration or send notifications.
This test makes one real model request; never use it as an offline unit test.
"""
from __future__ import annotations

import argparse
from dataclasses import replace
import json
import logging
from pathlib import Path
import secrets
import socket
import sys
import tempfile
import time
import uuid


def main() -> None:
    if hasattr(sys.stdout, 'reconfigure'):
        sys.stdout.reconfigure(encoding='utf-8')
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--lark-root', type=Path, required=True)
    args = parser.parse_args()
    root = args.lark_root.resolve()
    sys.path[:0] = [str(root), str(root.parent)]
    from dotenv import load_dotenv
    load_dotenv(root / '.env')
    from bot.domain import UserRoleProfile
    from bot.web_chat import WebChatServer
    from native_agent.config import NativeAgentConfig
    from providers.native_adapter import NativeAgentProvider

    logging.getLogger().setLevel(logging.ERROR)
    with tempfile.TemporaryDirectory(prefix='net-world-native-smoke-') as temp:
        cfg = NativeAgentConfig.from_env(cwd=root / 'public-agents', log_file=Path(temp) / 'native.log')
        if not cfg.has_credentials:
            print(json.dumps({'verified': False, 'reason': 'native credentials unavailable'}))
            return
        cfg = replace(cfg, timeout=45, log_file=Path(temp) / 'native.log')
        provider = NativeAgentProvider(cfg)
        profile = UserRoleProfile('web-integration-test', roles=('chat',), allow_work=False, allow_chat=True)
        token = secrets.token_urlsafe(32)
        server = WebChatServer(provider=provider, profile_resolver=lambda _: profile,
                               user_id=profile.user_open_id, token=token,
                               db_path=Path(temp) / 'chat.sqlite', port=0, node_id='isolated-native-test')

        def request(op, **payload):
            with socket.create_connection(('127.0.0.1', server.bound_port), timeout=65) as conn:
                conn.sendall((json.dumps({'id': uuid.uuid4().hex, 'op': op, 'token': token, **payload}) + '\n').encode())
                events = []
                with conn.makefile('rb') as reader:
                    for line in reader:
                        frame = json.loads(line)
                        if frame['type'] == 'event':
                            events.append(frame['event'])
                        elif frame['type'] == 'result':
                            return frame['data'], events
                        elif frame['type'] == 'error':
                            raise RuntimeError(frame['error'])
            raise RuntimeError('unexpected EOF')

        try:
            server.start()
            session, _ = request('session_create', title='隔离原生代理验证')
            sent, _ = request('turn_send', session_id=session['session']['id'],
                              text='这是一条网页入口集成测试。不要调用任何工具，不要读取或修改文件。请只回复：网页原生代理测试成功。')
            start = time.monotonic()
            result, events = request('turn_events', session_id=session['session']['id'], turn_id=sent['turn_id'], after_seq=0)
            print(json.dumps({'verified': result['status'] == 'completed', 'status': result['status'],
                              'model': cfg.model, 'answer': result['answer'],
                              'event_count': len(events), 'elapsed_seconds': round(time.monotonic() - start, 2),
                              'error': result['error']}, ensure_ascii=False))
            if result['status'] != 'completed':
                raise SystemExit(1)
        finally:
            server.stop()
            provider.shutdown()


if __name__ == '__main__':
    main()
