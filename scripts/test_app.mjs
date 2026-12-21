// Pure frontend reducer/render tests, not a substitute for a visible Browser UI review.
import test from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import vm from 'node:vm';

const source = readFileSync(new URL('../web/app.js', import.meta.url), 'utf8')
  .replace(/^import[^\n]+\n/, '')
  .split("$('boot-notice').hidden = true;")[0];
class FakeNode {
  constructor(tag) { this.tag = tag; this.children = []; this.textContent = ''; this.className = ''; }
  append(...nodes) { this.children.push(...nodes); }
  replaceChildren(...nodes) { this.children = nodes; }
  setAttribute() {}
  addEventListener() {}
}
function setup(saved = {}) {
  const document = {
    createElement: tag => new FakeNode(tag),
    createDocumentFragment: () => new FakeNode('#fragment'),
    createTextNode: text => { const n = new FakeNode('#text'); n.textContent = text; return n; },
  };
  const sandbox = {document, localStorage:{getItem:() => JSON.stringify(saved)}, URLSearchParams,
    location:{hash:''}, history:{replaceState(){}}, console};
  vm.runInNewContext(source + '\nglobalThis.api = {makeTurn,reduceEvent,nativeType,sanitizeValue,sessionDate,renderSafeText,readPreferences,safeError,state};', sandbox);
  return sandbox.api;
}
const event = (seq, kind, payload = {}) => ({seq,kind,payload});
const fresh = api => api.makeTurn({id:'turn'});

test('native event_type takes precedence over compatibility aliases', () => {
  const api=setup();
  assert.equal(api.nativeType({event_type:'model_output',event:'wrong',type:'wrong'}), 'model_output');
});
test('Chinese deltas followed by a native final snapshot do not duplicate text', () => {
  const api=setup(), turn=fresh(api);
  api.reduceEvent(turn,event(1,'step',{event_type:'model_output',output_kind:'text_delta',text_delta:'你好'}));
  api.reduceEvent(turn,event(2,'step',{event_type:'model_output',output_kind:'final_text',text:'你好，完整答复'}));
  api.reduceEvent(turn,event(3,'completed',{text:'你好，完整答复'}));
  assert.equal(turn.text,'你好，完整答复'); assert.equal(turn.status,'completed');
});
test('duplicate and old sequence numbers are ignored', () => {
  const api=setup(),turn=fresh(api);
  api.reduceEvent(turn,event(2,'step',{text_delta:'A'}));
  assert.equal(api.reduceEvent(turn,event(2,'step',{text_delta:'B'})),false);
  assert.equal(api.reduceEvent(turn,event(1,'step',{text_delta:'C'})),false);
  assert.equal(turn.text,'A');
});
test('a text reset starts a new public text segment', () => {
  const api=setup(),turn=fresh(api);
  api.reduceEvent(turn,event(1,'step',{text_delta:'旧'}));
  api.reduceEvent(turn,event(2,'step',{text_reset:true,text_delta:'新'}));
  assert.equal(turn.text,'新');
});
test('private reasoning and thoughts are not displayed', () => {
  const api=setup(),turn=fresh(api);
  api.reduceEvent(turn,event(1,'step',{event_type:'reasoning',text_delta:'PRIVATE'}));
  api.reduceEvent(turn,event(2,'step',{thought:true,text_delta:'PRIVATE'}));
  assert.equal(turn.text,'');
});
test('native tool start/end are grouped by exact call_id', () => {
  const api=setup(),turn=fresh(api);
  api.reduceEvent(turn,event(1,'step',{event_type:'tool_start',call_id:'c1',tool_name:'echo',args:{x:1}}));
  api.reduceEvent(turn,event(2,'step',{event_type:'tool_end',call_id:'c1',tool_name:'echo',status:'completed',result:'ok'}));
  assert.equal(turn.activities.length,1); assert.equal(turn.activities[0].status,'completed');
  assert.equal(turn.activities[0].steps.length,2);
});
test('a cancelled partial answer is authoritative and survives history reconstruction', () => {
  const api=setup();
  const turn=api.makeTurn({id:'t',status:'cancelled',answer:'部分正文',events:[event(1,'step',{text_delta:'部分'}),event(2,'cancelled',{text:'部分正文'})]});
  assert.equal(turn.text,'部分正文'); assert.equal(turn.status,'cancelled');
});
test('an explicitly empty completed answer clears partial text', () => {
  const api=setup(),turn=fresh(api);
  api.reduceEvent(turn,event(1,'step',{text_delta:'不要保留'}));
  api.reduceEvent(turn,event(2,'completed',{text:''}));
  assert.equal(turn.text,'');
});
test('terminal turns ignore late streamed content', () => {
  const api=setup(),turn=fresh(api);
  api.reduceEvent(turn,event(1,'completed',{text:'完成'}));
  api.reduceEvent(turn,event(2,'step',{text_delta:'迟到'}));
  assert.equal(turn.text,'完成');
});
test('only address and port preferences are loaded', () => {
  const api=setup({addr:'tc-fixture',port:19110,token:'FAKE-do-not-load'});
  assert.equal(JSON.stringify(api.readPreferences()),JSON.stringify({addr:'tc-fixture',port:19110}));
});
test('errors cannot render the in-memory web credential', () => {
  const api=setup();api.state.token='FAKE-private-only';
  assert.equal(api.safeError(new Error('failed FAKE-private-only')), 'failed [Token 已隐藏]');
});
test('Unix-second session timestamps are interpreted as seconds', () => {
  const api=setup(); const now=Date.now();
  assert.equal(api.sessionDate(Math.floor(now/1000)),api.sessionDate(Math.floor(now/1000)*1000));
});
test('remote HTML remains text, never an executable element', () => {
  const api=setup(),root=new FakeNode('root');
  api.renderSafeText(root,'<script>danger()</script>\n\n```html\n<img src=x onerror=danger()>\n```');
  const tags=[]; const text=[];
  const visit=n=>{tags.push(n.tag);text.push(n.textContent);n.children.forEach(visit);};
  visit(root);
  assert.ok(!tags.includes('script')&&!tags.includes('img'));
  assert.ok(text.join('').includes('<script>danger()</script>'));
});
