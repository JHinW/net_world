import test from 'node:test';
import assert from 'node:assert/strict';
import { JsonlDecoder, createMeshTransport, loadRuntime } from '../web/transport.js';

const encode = text => new TextEncoder().encode(text);
test('UTF-8 JSONL survives every byte split, including Chinese and supplementary characters', () => {
  const decoder = new JsonlDecoder(); const events = [];
  for (const byte of encode('{"text":"流式对话𠮷"}\r\n{"seq":2}\n')) events.push(...decoder.push(Uint8Array.of(byte)));
  decoder.finish(); assert.deepEqual(events, [{text:'流式对话𠮷'}, {seq:2}]);
});
test('multiple frames and blank lines', () => {
  assert.deepEqual(new JsonlDecoder().push(encode('\n{}\n  \n{"x":1}\n')), [{}, {x:1}]);
});
test('partial frames are not emitted', () => {
  const d = new JsonlDecoder(); assert.deepEqual(d.push(encode('{"x":')), []);
  assert.deepEqual(d.push(encode('1}\n')), [{x:1}]); d.finish();
});
test('oversize is counted in wire bytes, not JS code units', () => {
  assert.throws(() => new JsonlDecoder(10).push(encode('{"汉":"字"}\n')), /大小/);
});
test('incomplete and malformed frames fail explicitly', () => {
  const d = new JsonlDecoder(); d.push(encode('{"x":1}')); assert.throws(() => d.finish(), /断开/);
  assert.throws(() => new JsonlDecoder().push(encode('{oops}\n')), SyntaxError);
});
test('invalid UTF-8 rejected', () => {
  assert.throws(() => new JsonlDecoder().push(Uint8Array.of(0xff, 10)), TypeError);
});
test('input validation', () => {
  assert.throws(() => createMeshTransport({addr:'', token:'test'}), /地址/);
  assert.throws(() => createMeshTransport({addr:'tc',port:0,token:'test'}), /端口/);
  assert.throws(() => createMeshTransport({addr:'tc',token:''}), /凭证/);
});

// Deterministic transport-only fake. It never opens a real network connection.
let requests = [], frames = [], dialIds = [], dialOptions = [], closed = [];
globalThis.Go = class { constructor() { this.importObject = {}; } run() { globalThis.onNetWorldReady(); return new Promise(() => {}); } };
globalThis.fetch = async () => ({ok:true, arrayBuffer: async () => new ArrayBuffer(0)});
WebAssembly.instantiate = async () => ({instance:{}});
globalThis.netWorldDial = async opts => { dialIds.push(opts.id); dialOptions.push(opts); return opts.id; };
globalThis.netWorldWrite = async (id, bytes) => {
  const req = JSON.parse(new TextDecoder().decode(bytes)); requests.push(req);
  frames = req.op === 'turn_events'
    ? [encode(JSON.stringify({id,type:'event',event:{seq:1,kind:'step',payload:{text_delta:'你好'}}})+'\n'+JSON.stringify({id,type:'result',data:{done:true}})+'\n')]
    : [encode(JSON.stringify({id,type:'result',data:{ok:true}})+'\n')];
};
globalThis.netWorldRead = async () => frames.shift() ?? null;
globalThis.netWorldClose = id => { closed.push(id); };

test('insecure HTTP fails before downloading WASM', async () => {
  const descriptor = Object.getOwnPropertyDescriptor(globalThis, 'isSecureContext');
  const fetch = globalThis.fetch;
  let fetched = false;
  globalThis.fetch = async () => { fetched = true; throw new Error('should not fetch'); };
  Object.defineProperty(globalThis, 'isSecureContext', {value:false, configurable:true});
  try {
    assert.throws(() => createMeshTransport({addr:'tc-test',token:'FAKE-test-only'}), /HTTPS/);
    assert.equal(fetched,false);
  } finally {
    if (descriptor) Object.defineProperty(globalThis,'isSecureContext',descriptor);
    else delete globalThis.isSecureContext;
    globalThis.fetch = fetch;
  }
});

test('unsupported crypto API reports a useful error before runtime loading', () => {
  const descriptor=Object.getOwnPropertyDescriptor(globalThis,'crypto');
  Object.defineProperty(globalThis,'crypto',{value:{},configurable:true});
  try {
    assert.throws(() => createMeshTransport({addr:'tc-test',token:'FAKE-test-only'}), /新版浏览器.*HTTPS/);
  } finally { Object.defineProperty(globalThis,'crypto',descriptor); }
});

for (const mode of ['abort', 'close']) {
  test(`${mode} settles while shared WASM download is still pending`, async () => {
    const module = await import(`../web/transport.js?loading-cancel-${mode}`);
    const fetch = globalThis.fetch;
    let resolveFetch;
    globalThis.fetch = () => new Promise(resolve => { resolveFetch = resolve; });
    const t = module.createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
    const c = new AbortController();
    const before = dialIds.length;
    const request = t.request('health', {}, {signal:c.signal});
    // A second caller shares the same runtime and must remain usable.
    const other = module.createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
    const survivor = other.request('health');
    if (mode === 'abort') c.abort(); else t.close();
    let timer;
    try {
      await Promise.race([
        assert.rejects(request,{name:'AbortError'}),
        new Promise((_,reject) => {timer=setTimeout(() => reject(new Error('cancel waited for WASM')),500);}),
      ]);
      assert.equal(dialIds.length,before);
      resolveFetch({ok:true,arrayBuffer:async()=>new ArrayBuffer(0)});
      assert.deepEqual(await survivor,{ok:true});
      assert.equal(dialIds.length,before+1);
    } finally {
      clearTimeout(timer);
      resolveFetch({ok:true,arrayBuffer:async()=>new ArrayBuffer(0)});
      globalThis.fetch = fetch;
      t.close();other.close();
    }
  });
}

test('abort also settles while WASM instantiation is pending', async () => {
  const module=await import('../web/transport.js?instantiate-cancel');
  const instantiate=WebAssembly.instantiate;
  let started,finish;
  const entered=new Promise(resolve=>{started=resolve;});
  WebAssembly.instantiate=()=>{started();return new Promise(resolve=>{finish=resolve;});};
  const t=module.createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
  const c=new AbortController();
  const request=t.request('health',{}, {signal:c.signal});
  let timer;
  try {
    await entered;c.abort();
    await Promise.race([assert.rejects(request,{name:'AbortError'}),new Promise((_,reject)=>{timer=setTimeout(()=>reject(new Error('cancel waited for instantiate')),500);})]);
    finish({instance:{}});await module.loadRuntime();
  } finally {clearTimeout(timer);finish?.({instance:{}});WebAssembly.instantiate=instantiate;t.close();}
});

test('closing a transport releases its own peer lease only once', async () => {
  const releases = [];
  globalThis.netWorldReleasePeer = (...args) => releases.push(args);
  const t=createMeshTransport({addr:' tc-test ',token:'FAKE-test-only'});
  await t.request('health');
  const owner=dialOptions.at(-1).owner;
  t.close();t.close();
  assert.equal(releases.length,1);
  assert.equal(releases[0][0],owner);
  assert.equal(releases[0][1],'tc-test');
  assert.equal(typeof releases[0][0],'string');
  delete globalThis.netWorldReleasePeer;
});

test('two transports sharing an address have distinct owner leases', async () => {
  const releases=[];
  globalThis.netWorldReleasePeer=(...args)=>releases.push(args);
  const a=createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
  const b=createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
  try {
    await a.request('health');const aOwner=dialOptions.at(-1).owner;
    await b.request('health');const bOwner=dialOptions.at(-1).owner;
    assert.notEqual(aOwner,bOwner);
    a.close();
    await b.request('health');
    assert.equal(dialOptions.at(-1).owner,bOwner);
    assert.equal(releases.length,1);assert.equal(releases[0][0],aOwner);
  } finally {a.close();b.close();delete globalThis.netWorldReleasePeer;}
});

test('request IDs/op/token cannot be overwritten by payload; streams always closed', async () => {
  await loadRuntime(); const t=createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
  assert.deepEqual(await t.request('health', {id:'evil',op:'delete',token:'evil'}), {ok:true});
  assert.equal(requests.at(-1).op,'health'); assert.equal(requests.at(-1).token,'FAKE-test-only');
  assert.equal(requests.at(-1).id,dialIds.at(-1)); assert.ok(closed.includes(dialIds.at(-1)));
});
test('stream events delivered before result', async () => {
  const received=[]; const t=createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
  assert.deepEqual(await t.events({turn_id:'t1'}, e => received.push(e)), {done:true});
  assert.equal(received[0].payload.text_delta,'你好');
});
test('aborted and closed transports reject', async () => {
  const t=createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});const c=new AbortController();c.abort();
  await assert.rejects(t.request('health', {}, {signal:c.signal}), {name:'AbortError'});
  t.close(); await assert.rejects(t.request('health'), /关闭/);
});
test('response ID mismatch fails closed and releases its stream', async () => {
  const write = globalThis.netWorldWrite;
  globalThis.netWorldWrite = async () => { frames = [encode('{"id":"wrong","type":"result","data":{}}\n')]; };
  try {
    const t = createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
    await assert.rejects(t.request('health'), /ID/);
    assert.ok(closed.includes(dialIds.at(-1)));
  } finally { globalThis.netWorldWrite = write; }
});
test('EOF without a terminal result is not success', async () => {
  const write = globalThis.netWorldWrite;
  globalThis.netWorldWrite = async () => { frames = []; };
  try {
    const t = createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
    await assert.rejects(t.request('health'), /完成确认/);
    assert.ok(closed.includes(dialIds.at(-1)));
  } finally { globalThis.netWorldWrite = write; }
});
test('bounded session histories larger than one MiB are supported', async () => {
  const write = globalThis.netWorldWrite;
  globalThis.netWorldWrite = async id => { frames = [encode(JSON.stringify({id,type:'result',data:{text:'x'.repeat(2 * 1024 * 1024)}})+'\n')]; };
  try {
    const t=createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
    assert.equal((await t.request('session_get', {session_id:'t'})).text.length,2 * 1024 * 1024);
  } finally { globalThis.netWorldWrite = write; }
});
test('oversize outgoing requests are rejected and closed', async () => {
  const t = createMeshTransport({addr:'tc-test',token:'FAKE-test-only'});
  await assert.rejects(t.request('turn_send', {text:'x'.repeat(1024 * 1024)}), /1 MiB/);
  assert.ok(closed.includes(dialIds.at(-1)));
});
