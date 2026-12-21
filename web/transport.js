// Generic JSONL RPC over browser tailcat TCP. No business traffic goes to the
// static host. Token is held by this object in memory, never persisted.
let runtime;
export function loadRuntime() {
  if (runtime) return runtime;
  runtime = (async () => {
    if (typeof globalThis.Go !== 'function') throw new Error('缺少 wasm_exec.js，请先运行构建脚本');
    let notify;
    const ready = new Promise(resolve => { notify = resolve; });
    globalThis.onNetWorldReady = notify;
    const go = new globalThis.Go();
    const response = await fetch(new URL('./main.wasm', import.meta.url));
    if (!response.ok) throw new Error(`无法加载 main.wasm (${response.status})，请先构建网页`);
    const bytes = await response.arrayBuffer();
    const { instance } = await WebAssembly.instantiate(bytes, go.importObject);
    // The Go program stays alive; its completion is not the ready signal.
    const running = go.run(instance);
    await Promise.race([ready, running.then(() => { throw new Error('WASM 运行时意外退出'); })]);
    delete globalThis.onNetWorldReady;
  })().catch(error => { runtime = undefined; throw error; });
  return runtime;
}

export class JsonlDecoder {
  constructor(limit = 1024 * 1024) {
    this.limit = limit;
    this.decoder = new TextDecoder('utf-8', { fatal: true });
    this.pending = '';
    this.pendingBytes = 0;
  }
  push(bytes) {
    const output = [];
    // Track actual UTF-8 wire bytes, including split multibyte characters.
    let start = 0;
    for (let i = 0; i < bytes.length; i++) {
      if (bytes[i] !== 10) continue;
      this.pendingBytes += i - start;
      if (this.pendingBytes > this.limit) throw new Error('响应帧超过大小限制');
      this.pending += this.decoder.decode(bytes.subarray(start, i), { stream: true });
      this.pending += this.decoder.decode();
      if (this.pending.trim()) output.push(JSON.parse(this.pending));
      this.pending = ''; this.pendingBytes = 0; start = i + 1;
    }
    this.pendingBytes += bytes.length - start;
    if (this.pendingBytes > this.limit) throw new Error('响应帧超过大小限制');
    this.pending += this.decoder.decode(bytes.subarray(start), { stream: true });
    return output;
  }
  finish() {
    this.pending += this.decoder.decode();
    if (this.pending.trim()) throw new Error('连接在完整响应到达前断开');
  }
}

function checkBrowserEnvironment() {
  if (globalThis.isSecureContext === false) {
    throw new Error('连接需要安全环境：请使用 HTTPS 网站，或在本机通过 http://localhost 打开；手机不能通过普通局域网 HTTP 连接');
  }
  if (typeof globalThis.crypto?.randomUUID !== 'function') {
    throw new Error('当前浏览器不支持安全连接所需的 crypto.randomUUID，请使用新版浏览器和 HTTPS');
  }
}

// Cancelling one caller must not cancel the shared runtime used by others.
function waitForRuntime(signal) {
  if (signal.aborted) return Promise.reject(new DOMException('操作已取消', 'AbortError'));
  return new Promise((resolve, reject) => {
    const cleanup = () => signal.removeEventListener('abort', abort);
    const abort = () => { cleanup(); reject(new DOMException('操作已取消', 'AbortError')); };
    signal.addEventListener('abort', abort, { once: true });
    loadRuntime().then(
      value => { cleanup(); resolve(value); },
      error => { cleanup(); reject(error); },
    );
  });
}

export function createMeshTransport({ addr, port = 19110, token, derpMapURL = '' }) {
  if (!addr?.trim()) throw new Error('请填写节点 tc 地址');
  if (!Number.isInteger(Number(port)) || Number(port) < 1 || Number(port) > 65535) throw new Error('端口必须为 1–65535');
  if (!token) throw new Error('请填写网页访问凭证');
  checkBrowserEnvironment();
  const owner = crypto.randomUUID();
  let closed = false;
  const lifetime = new AbortController();
  const active = new Set();
  async function exchange(op, payload, onEvent, { signal } = {}) {
    if (closed) throw new Error('连接已关闭');
    if (signal?.aborted) throw new DOMException('操作已取消', 'AbortError');
    const waiting = new AbortController();
    const abortWaiting = () => waiting.abort();
    lifetime.signal.addEventListener('abort', abortWaiting, { once: true });
    signal?.addEventListener('abort', abortWaiting, { once: true });
    try {
      await waitForRuntime(waiting.signal);
    } finally {
      lifetime.signal.removeEventListener('abort', abortWaiting);
      signal?.removeEventListener('abort', abortWaiting);
    }
    if (closed || signal?.aborted) throw new DOMException('操作已取消', 'AbortError');
    const id = crypto.randomUUID();
    const close = () => globalThis.netWorldClose(id);
    active.add(close);
    signal?.addEventListener('abort', close, { once: true });
    try {
      // Dial registers cancellation before returning its Promise.
      await globalThis.netWorldDial({ id, owner, addr: addr.trim(), port: Number(port), derpMapURL });
      if (closed || signal?.aborted) throw new DOMException('操作已取消', 'AbortError');
      const request = new TextEncoder().encode(JSON.stringify({ ...payload, id, op, token }) + '\n');
      if (request.byteLength > 1024 * 1024) throw new Error('请求超过 1 MiB');
      await globalThis.netWorldWrite(id, request);
      // A session history may contain 4 MiB of stored text/events, plus JSON
      // escaping and metadata. Event streams still use small 1 MiB frames.
      const decoder = new JsonlDecoder(onEvent ? 1024 * 1024 : 32 * 1024 * 1024);
      for (;;) {
        const bytes = await globalThis.netWorldRead(id);
        if (bytes === null) { decoder.finish(); throw new Error('连接关闭，尚未收到完成确认'); }
        for (const frame of decoder.push(bytes)) {
          if (frame.id !== id) throw new Error('响应关联 ID 不匹配');
          if (frame.type === 'error') throw new Error(frame.error || '远端请求失败');
          if (frame.type === 'event') {
            if (!onEvent || !frame.event || !Number.isSafeInteger(frame.event.seq)) throw new Error('无效的流式事件');
            onEvent(frame.event);
          } else if (frame.type === 'result') return frame.data;
          else if (frame.type !== 'heartbeat') throw new Error('未知的响应类型');
        }
      }
    } catch (error) {
      if (signal?.aborted || closed) throw new DOMException('操作已取消', 'AbortError');
      throw error;
    } finally {
      signal?.removeEventListener('abort', close);
      close(); active.delete(close);
    }
  }
  return {
    request: (op, payload = {}, options = {}) => exchange(op, payload, null, options),
    events: (payload, onEvent, options = {}) => exchange('turn_events', payload, onEvent, options),
    close() {
      if (closed) return;
      closed = true;
      lifetime.abort();
      for (const close of active) close();
      active.clear();
      globalThis.netWorldReleasePeer?.(owner, addr.trim(), derpMapURL);
    },
  };
}
