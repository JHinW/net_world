import { createMeshTransport } from './transport.js';

const $ = (id) => document.getElementById(id);
const TERMINAL = new Set(['completed', 'failed', 'cancelled', 'interrupted']);
const STATUS_LABELS = { running: '正在生成', pending: '等待开始', queued: '等待开始', started: '正在生成', cancelling: '正在停止', completed: '已完成', failed: '生成失败', cancelled: '已停止', interrupted: '任务中断' };
const PREFERENCES_KEY = 'mesh-chat.node-preferences';
const PRIVATE_KEYS = /^(?:thought.*|thinking.*|reasoning.*|private_thought.*|analysis|chain_of_thought)$/i;
const PRIVATE_OUTPUT = /(?:thought|thinking|reasoning|analysis)/i;

function readPreferences() {
  try {
    const saved = JSON.parse(localStorage.getItem(PREFERENCES_KEY) || '{}');
    const port = Number(saved.port);
    return { addr: typeof saved.addr === 'string' ? saved.addr.slice(0, 8192) : '', port: Number.isInteger(port) && port > 0 && port <= 65535 ? port : 19110 };
  } catch { return { addr: '', port: 19110 }; }
}

const state = {
  preferences: readPreferences(), token: '', transport: null, connection: 'idle', health: null,
  connectionEpoch: 0, sessionEpoch: 0, streamEpoch: 0, connectionController: null,
  listController: null, sessionController: null, streamController: null,
  sessions: [], session: null, selectedId: null, turns: [], loading: false,
  listLoading: false, listError: '', creating: false, sending: false, cancelling: false,
  uncertainSend: false, following: 'idle', action: null, actionBusy: false, noticeAction: null,
};

function element(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

function icon(name, className = '') {
  const node = document.createElementNS('http://www.w3.org/2000/svg', 'svg');
  node.setAttribute('class', `icon ${className}`.trim());
  node.setAttribute('aria-hidden', 'true');
  const use = document.createElementNS('http://www.w3.org/2000/svg', 'use');
  use.setAttribute('href', `#i-${name}`);
  node.append(use);
  return node;
}

function labelValue(value) {
  if (typeof value === 'string') return value;
  if (typeof value === 'number' && Number.isFinite(value)) return String(value);
  if (value && typeof value === 'object') {
    for (const key of ['name', 'id', 'model', 'addr', 'address']) {
      if (typeof value[key] === 'string' && value[key]) return value[key];
    }
  }
  return '';
}

function isTerminal(status) { return TERMINAL.has(status); }
function isAbort(error) { return error?.name === 'AbortError'; }
function currentTransport(transport, epoch) { return state.transport === transport && state.connectionEpoch === epoch; }
function safeError(error) {
  let text = typeof error === 'string' ? error : typeof error?.message === 'string' ? error.message : '请求失败，请检查节点连接后重试。';
  if (state.token) {
    text = text.split(state.token).join('[Token 已隐藏]');
    text = text.split(encodeURIComponent(state.token)).join('[Token 已隐藏]');
  }
  return text.slice(0, 1500);
}

function announce(text) { $('announcer').textContent = text; }
function showNotice(text, { error = false, actionLabel = '', action = null } = {}) {
  $('notice-text').textContent = text;
  $('notice').classList.toggle('error', error);
  $('notice').hidden = false;
  $('notice-action').textContent = actionLabel;
  $('notice-action').hidden = !action;
  state.noticeAction = action;
}
function clearNotice() { $('notice').hidden = true; state.noticeAction = null; }

function storedSessionId() {
  try { return new URLSearchParams(location.hash.slice(1)).get('session'); } catch { return null; }
}
function rememberSession(id) {
  const hash = id ? `#session=${encodeURIComponent(id)}` : '';
  history.replaceState(null, '', `${location.pathname}${location.search}${hash}`);
}

function activeTurn() {
  if (!state.session) return null;
  const active = state.session.active_turn;
  if (active && !isTerminal(active.status)) {
    const turn = state.turns.find((item) => item.id === active.id);
    if (turn && !isTerminal(turn.status)) return turn;
  }
  return [...state.turns].reverse().find((turn) => !isTerminal(turn.status)) || null;
}

function updateConnection() {
  const nodeName = labelValue(state.health?.node);
  const modelName = labelValue(state.health?.model);
  const labels = { idle: '未连接', connecting: '连接中…', connected: nodeName ? `已连接 · ${nodeName}` : '已连接', error: '连接失败' };
  $('connection-label').textContent = labels[state.connection];
  $('connection-status').title = labels[state.connection];
  $('connection-status').setAttribute('aria-label', `${labels[state.connection]}，打开连接设置`);
  $('connection-dot').className = `status-dot ${state.connection}`;
  $('model-label').hidden = state.connection !== 'connected' || !modelName;
  $('model-label').textContent = modelName ? `模型 · ${modelName}` : '';
  $('model-label').title = modelName;
  $('disconnect').hidden = state.connection !== 'connected';
  updateControls();
  updateWelcome();
}

function updateControls() {
  const connected = state.connection === 'connected';
  const active = activeTurn();
  const busy = state.loading || state.creating || state.sending;
  $('new-session').disabled = !connected || state.creating || state.sending;
  $('refresh-sessions').disabled = !connected || state.listLoading || state.sending;
  $('message-input').disabled = !connected || busy;
  $('message-input').placeholder = active ? '生成中，可以先写下一条消息…' : '描述你的问题，或想要完成的事情…';
  $('send-message').hidden = !!active;
  $('send-message').disabled = !connected || busy || !!active || state.uncertainSend || !$('message-input').value.trim();
  $('send-message').setAttribute('aria-label', state.sending ? '正在发送消息' : '发送消息');
  $('stop-turn').hidden = !active;
  $('stop-turn').disabled = !connected || state.cancelling || active?.status === 'cancelling';
  $('stop-turn').querySelector('span').textContent = state.cancelling || active?.status === 'cancelling' ? '正在停止…' : '停止生成';
  $('keyboard-hint').hidden = !!active || state.sending;
  $('composer-context-text').textContent = state.creating ? '正在创建独立会话…' : state.sending ? '正在发送…' : state.loading ? '正在读取会话…' : connected ? `原生 Agent · ${state.preferences.addr}:${state.preferences.port}` : '请先连接节点';
  $('composer').setAttribute('aria-busy', String(state.sending));
  $('session-list').querySelectorAll('button').forEach((button) => { button.disabled = !connected || state.sending || state.creating; });
  $('turn-status').replaceChildren();
  $('turn-status').hidden = !active;
  if (active) {
    if (state.following === 'following') $('turn-status').append(element('span', 'spinner'));
    const description = state.following === 'paused' ? '接收已中断，远端任务可能仍在运行。' : active.status === 'cancelling' ? '正在请求停止，等待远端确认…' : 'Agent 正在工作，切换会话不会停止远端任务。';
    $('turn-status').append(element('span', '', description));
    if (state.following === 'paused') {
      const retry = element('button', 'text-button', '恢复接收');
      retry.type = 'button';
      retry.addEventListener('click', () => loadSession(state.selectedId));
      $('turn-status').append(retry);
    }
  }
}

function updateWelcome() {
  $('welcome').hidden = state.loading || state.turns.length > 0;
  $('history-loading').hidden = !state.loading;
  const connected = state.connection === 'connected';
  $('welcome-connect').hidden = connected;
  $('welcome-connect').disabled = state.connection === 'connecting';
  $('welcome-title').textContent = state.session ? '新会话，新的开始。' : '今天，想一起完成什么？';
  $('welcome-description').textContent = connected ? '原生 Agent 已就绪。描述一个问题，或一起推进你的下一个想法。\n消息与执行记录会保存在当前远端会话。' : state.preferences.addr ? '节点地址已记住。重新输入 Web Token 即可读取会话，\n并继续接收刷新前仍在运行的任务。' : '连接你的 tc 节点，与原生 Agent 对话。\n每个新会话都是一个独立的工作空间。';
  $('welcome-description').style.whiteSpace = 'pre-line';
}

function sessionDate(value) {
  const date = new Date(typeof value === 'number' && value < 1e12 ? value * 1000 : value);
  if (!value || Number.isNaN(date.getTime())) return '远端会话';
  const now = new Date();
  if (date.toDateString() === now.toDateString()) return `今天 ${date.toLocaleTimeString('zh-CN', { hour: '2-digit', minute: '2-digit' })}`;
  return date.toLocaleDateString('zh-CN', { month: 'short', day: 'numeric' });
}

function renderSessions() {
  const query = $('session-search').value.trim().toLocaleLowerCase();
  const visible = state.sessions.filter((session) => (session.title || '未命名会话').toLocaleLowerCase().includes(query));
  const fragment = document.createDocumentFragment();
  for (const session of visible) {
    const row = element('div', `session-row${session.id === state.selectedId ? ' selected' : ''}`);
    row.setAttribute('role', 'listitem');
    const select = element('button', 'session-select');
    select.type = 'button';
    select.title = session.title || '未命名会话';
    if (session.id === state.selectedId) select.setAttribute('aria-current', 'true');
    select.append(icon('chat'));
    const content = element('span', 'session-row-content');
    content.append(element('span', 'session-name', session.title || '未命名会话'));
    const meta = element('span', 'session-meta', sessionDate(session.updated_at || session.created_at));
    if (session.active_turn && !isTerminal(session.active_turn.status)) meta.append(element('span', 'session-active', '· 运行中'));
    content.append(meta);
    select.append(content);
    select.addEventListener('click', () => { closeSidebar(); loadSession(session.id); });
    const actions = element('div', 'session-actions');
    for (const [mode, iconName, label] of [['rename', 'edit', '重命名'], ['delete', 'trash', '删除']]) {
      const button = element('button', `icon-button${mode === 'delete' ? ' danger' : ''}`);
      button.type = 'button';
      button.setAttribute('aria-label', `${label}会话：${session.title || '未命名会话'}`);
      button.title = label;
      button.append(icon(iconName));
      button.addEventListener('click', () => openSessionAction(mode, session));
      actions.append(button);
    }
    row.append(select, actions);
    fragment.append(row);
  }
  $('session-list').replaceChildren(fragment);
  $('session-list').setAttribute('aria-busy', String(state.listLoading));
  $('session-list-state').hidden = visible.length > 0 && !state.listLoading && !state.listError;
  $('session-list-state').textContent = state.listLoading ? '正在读取会话…' : state.listError ? `读取失败：${state.listError}` : state.connection !== 'connected' ? '连接节点后，在这里查看会话。' : query ? '没有找到匹配的会话。' : '还没有会话。点击「新建会话」开始。';
  updateControls();
}

function abortFollowing() {
  state.streamEpoch += 1;
  state.streamController?.abort();
  state.streamController = null;
  state.following = 'idle';
}

function clearRemoteState({ preserveHash = true } = {}) {
  state.sessionEpoch += 1;
  state.sessionController?.abort();
  state.listController?.abort();
  abortFollowing();
  state.sessionController = null;
  state.sessions = [];
  state.session = null;
  state.selectedId = null;
  state.turns = [];
  state.loading = false;
  state.listLoading = false;
  state.listError = '';
  state.creating = false;
  state.sending = false;
  state.cancelling = false;
  state.uncertainSend = false;
  $('messages').replaceChildren();
  $('message-input').value = '';
  $('conversation-title').textContent = '新会话';
  if (!preserveHash) rememberSession(null);
  autoSizeInput();
  renderSessions();
  updateWelcome();
}

function disconnect() {
  state.connectionEpoch += 1;
  state.connectionController?.abort();
  state.transport?.close();
  state.transport = null;
  state.token = '';
  state.health = null;
  state.connection = 'idle';
  $('web-token').value = '';
  clearRemoteState();
  clearNotice();
  setConnectingForm(false);
  updateConnection();
  announce('已断开连接，远端运行中的任务不会因此停止。');
}

function setConnectingForm(busy) {
  $('connect-submit').disabled = busy;
  $('node-address').disabled = busy;
  $('node-port').disabled = busy;
  $('web-token').disabled = busy;
  $('connect-spinner').hidden = !busy;
  $('connect-submit-label').textContent = busy ? '连接中…' : '连接节点';
}

function openSettings() {
  $('node-address').value = state.preferences.addr;
  $('node-port').value = String(state.preferences.port);
  $('web-token').value = state.token;
  $('web-token').type = 'password';
  $('toggle-token').textContent = '显示';
  $('toggle-token').setAttribute('aria-label', '显示 Web Token');
  $('toggle-token').setAttribute('aria-pressed', 'false');
  $('settings-error').hidden = true;
  closeSidebar();
  if (!$('settings-dialog').open) $('settings-dialog').showModal();
  if (state.preferences.addr) $('web-token').focus();
}

function closeSettings() {
  if (state.connection === 'connecting') disconnect();
  $('settings-dialog').close();
  $('web-token').type = 'password';
}

async function connect(event) {
  event.preventDefault();
  if (state.connection === 'connecting') return;
  const addr = $('node-address').value.trim();
  const port = Number($('node-port').value);
  const token = $('web-token').value;
  if (!addr || !token.trim() || !Number.isInteger(port) || port < 1 || port > 65535) {
    $('settings-error').textContent = '请填写节点地址、有效端口和独立 Web Token。';
    $('settings-error').hidden = false;
    return;
  }
  const oldAddress = state.preferences.addr;
  const oldPort = state.preferences.port;
  state.connectionEpoch += 1;
  const epoch = state.connectionEpoch;
  state.connectionController?.abort();
  state.transport?.close();
  state.transport = null;
  state.preferences = { addr, port };
  state.token = token;
  state.health = null;
  state.connection = 'connecting';
  clearRemoteState({ preserveHash: oldAddress === addr && oldPort === port });
  clearNotice();
  $('settings-error').hidden = true;
  setConnectingForm(true);
  updateConnection();
  try {
    // Deliberately persist only these two preferences. Credentials stay in page memory.
    try { localStorage.setItem(PREFERENCES_KEY, JSON.stringify({ addr, port })); } catch { /* Storage may be unavailable in a private browser. */ }
    const transport = createMeshTransport({ addr, port, token });
    state.transport = transport;
    const controller = new AbortController();
    state.connectionController = controller;
    const health = await transport.request('health', {}, { signal: controller.signal });
    if (!currentTransport(transport, epoch)) return;
    if (!health || typeof health !== 'object') throw new Error('节点返回了无效的健康检查结果。');
    state.health = health;
    state.connection = 'connected';
    setConnectingForm(false);
    updateConnection();
    $('settings-dialog').close();
    $('web-token').type = 'password';
    announce('已连接节点，正在读取远端会话。');
    await loadSessions({ select: true });
  } catch (error) {
    if (epoch !== state.connectionEpoch || isAbort(error)) return;
    state.transport?.close();
    state.transport = null;
    state.connection = 'error';
    state.health = null;
    $('settings-error').textContent = `无法连接：${safeError(error)}`;
    $('settings-error').hidden = false;
    setConnectingForm(false);
    updateConnection();
    renderSessions();
    announce('连接失败，请检查连接设置。');
  }
}

function normalizeSession(session) {
  if (!session || typeof session.id !== 'string' || !session.id) throw new Error('节点返回了无效的会话数据。');
  return { ...session, title: typeof session.title === 'string' ? session.title : '未命名会话' };
}

async function loadSessions({ select = false } = {}) {
  if (state.connection !== 'connected') return false;
  state.listController?.abort();
  const controller = new AbortController();
  state.listController = controller;
  const transport = state.transport;
  const epoch = state.connectionEpoch;
  state.listLoading = true;
  state.listError = '';
  renderSessions();
  try {
    const data = await transport.request('session_list', {}, { signal: controller.signal });
    if (!currentTransport(transport, epoch) || controller.signal.aborted) return false;
    if (!Array.isArray(data?.sessions)) throw new Error('节点返回了无效的会话列表。');
    state.sessions = data.sessions.map(normalizeSession);
    state.listLoading = false;
    renderSessions();
    if (select && !state.selectedId) {
      const remembered = storedSessionId();
      const session = state.sessions.find((item) => item.id === remembered) || state.sessions[0];
      if (remembered && !state.sessions.some((item) => item.id === remembered)) showNotice('之前的会话不在当前节点，可能已被删除。');
      if (session) await loadSession(session.id);
    }
    return true;
  } catch (error) {
    if (!currentTransport(transport, epoch) || controller.signal.aborted || isAbort(error)) return false;
    state.listLoading = false;
    state.listError = safeError(error);
    renderSessions();
    showNotice(`会话列表读取失败：${state.listError}`, { error: true, actionLabel: '重试', action: () => loadSessions({ select: !state.selectedId }) });
    return false;
  }
}

function makeTurn(record) {
  const turn = {
    id: record.id, userText: typeof record.user_text === 'string' ? record.user_text : '',
    text: '', status: 'running', error: '', lastSeq: -1, model: '', elapsed: '',
    activities: [], toolIndex: new Map(), renderQueued: false, refs: null,
  };
  const events = Array.isArray(record.events) ? [...record.events].sort((a, b) => Number(a.seq) - Number(b.seq)) : [];
  for (const event of events) reduceEvent(turn, event);
  if (typeof record.status === 'string') turn.status = record.status;
  if (typeof record.answer === 'string' && (isTerminal(turn.status) || !turn.text)) turn.text = record.answer;
  if (typeof record.error === 'string' && record.error) turn.error = safeError(record.error);
  return turn;
}

async function loadSession(id) {
  if (!id || state.connection !== 'connected' || state.sending || state.creating) return;
  const transport = state.transport;
  const connectionEpoch = state.connectionEpoch;
  const epoch = ++state.sessionEpoch;
  state.sessionController?.abort();
  abortFollowing();
  const controller = new AbortController();
  state.sessionController = controller;
  state.selectedId = id;
  state.session = state.sessions.find((item) => item.id === id) || { id, title: '会话', active_turn: null };
  state.turns = [];
  state.loading = true;
  state.cancelling = false;
  clearNotice();
  $('messages').replaceChildren();
  $('conversation-title').textContent = state.session.title;
  rememberSession(id);
  renderSessions();
  updateWelcome();
  updateControls();
  try {
    const data = await transport.request('session_get', { session_id: id }, { signal: controller.signal });
    if (!currentTransport(transport, connectionEpoch) || epoch !== state.sessionEpoch || controller.signal.aborted) return;
    state.session = normalizeSession(data?.session);
    if (!Array.isArray(data.turns)) throw new Error('节点返回了无效的会话历史。');
    state.turns = data.turns.filter((turn) => typeof turn?.id === 'string').map(makeTurn);
    if (state.session.active_turn && !isTerminal(state.session.active_turn.status) && !state.turns.some((turn) => turn.id === state.session.active_turn.id)) {
      state.turns.push(makeTurn({ id: state.session.active_turn.id, status: state.session.active_turn.status || 'running' }));
    }
    state.loading = false;
    state.uncertainSend = false;
    upsertSession(state.session);
    $('conversation-title').textContent = state.session.title;
    $('messages').replaceChildren();
    for (const turn of state.turns) mountTurn(turn);
    renderSessions();
    updateWelcome();
    updateControls();
    scrollToLatest();
    const active = activeTurn();
    if (active) {
      announce('已恢复会话，继续接收正在运行的任务。');
      followTurn(active);
    }
  } catch (error) {
    if (!currentTransport(transport, connectionEpoch) || epoch !== state.sessionEpoch || controller.signal.aborted || isAbort(error)) return;
    state.loading = false;
    // Do not allow a new turn until the remote history has been reconciled.
    state.uncertainSend = true;
    updateWelcome();
    updateControls();
    showNotice(`会话读取失败：${safeError(error)}`, { error: true, actionLabel: '重新读取', action: () => loadSession(id) });
  }
}

function upsertSession(session) {
  const index = state.sessions.findIndex((item) => item.id === session.id);
  if (index >= 0) state.sessions[index] = session;
  else state.sessions.unshift(session);
}

function activateNewSession(session) {
  state.sessionEpoch += 1;
  state.sessionController?.abort();
  state.listController?.abort();
  state.listLoading = false;
  state.listError = '';
  abortFollowing();
  state.session = session;
  state.selectedId = session.id;
  state.turns = [];
  state.loading = false;
  state.cancelling = false;
  state.uncertainSend = false;
  upsertSession(session);
  $('conversation-title').textContent = session.title;
  $('messages').replaceChildren();
  rememberSession(session.id);
  clearNotice();
  renderSessions();
  updateWelcome();
  updateControls();
  scrollToLatest();
}

async function newSession() {
  if (state.connection !== 'connected' || state.creating || state.sending) return;
  const transport = state.transport;
  const epoch = state.connectionEpoch;
  state.creating = true;
  updateControls();
  try {
    const data = await transport.request('session_create', {});
    if (!currentTransport(transport, epoch)) return;
    const session = normalizeSession(data?.session);
    activateNewSession(session);
    closeSidebar();
    announce('已创建独立会话。');
  } catch (error) {
    if (!currentTransport(transport, epoch) || isAbort(error)) return;
    showNotice(`创建会话失败：${safeError(error)}`, { error: true });
  } finally {
    if (currentTransport(transport, epoch)) {
      state.creating = false;
      updateControls();
      $('message-input').focus();
    }
  }
}

async function sendMessage(event) {
  event?.preventDefault();
  const text = $('message-input').value.trim();
  if (!text || state.connection !== 'connected' || state.sending || state.creating || state.loading || state.uncertainSend || activeTurn()) return;
  const transport = state.transport;
  const epoch = state.connectionEpoch;
  const originalDraft = $('message-input').value;
  let sendAttempted = false;
  state.sending = true;
  clearNotice();
  updateControls();
  try {
    if (!state.session) {
      const created = await transport.request('session_create', {});
      if (!currentTransport(transport, epoch)) return;
      activateNewSession(normalizeSession(created?.session));
    }
    const sessionId = state.session.id;
    sendAttempted = true;
    const result = await transport.request('turn_send', { session_id: sessionId, text });
    if (!currentTransport(transport, epoch)) return;
    if (typeof result?.turn_id !== 'string' || !result.turn_id) throw new Error('节点未返回任务编号。');
    if ($('message-input').value === originalDraft) $('message-input').value = '';
    autoSizeInput();
    const turn = makeTurn({ id: result.turn_id, user_text: text, status: 'running' });
    state.session.active_turn = { id: result.turn_id, status: 'running' };
    state.turns.push(turn);
    mountTurn(turn);
    renderSessions();
    updateWelcome();
    scrollToLatest();
    followTurn(turn);
    announce('消息已发送，Agent 正在工作。');
  } catch (error) {
    if (!currentTransport(transport, epoch) || isAbort(error)) return;
    state.uncertainSend = sendAttempted;
    const description = sendAttempted ? `发送结果未确认：${safeError(error)}。请先读取会话确认是否已经开始，避免重复发送。` : `无法创建会话：${safeError(error)}`;
    showNotice(description, { error: true, actionLabel: sendAttempted ? '读取会话确认' : '', action: sendAttempted ? () => loadSession(state.selectedId) : null });
  } finally {
    if (currentTransport(transport, epoch)) {
      state.sending = false;
      updateControls();
      $('message-input').focus();
    }
  }
}

async function followTurn(turn) {
  abortFollowing();
  const epoch = state.streamEpoch;
  const transport = state.transport;
  const connectionEpoch = state.connectionEpoch;
  const sessionId = state.selectedId;
  const controller = new AbortController();
  state.streamController = controller;
  state.following = 'following';
  updateControls();
  const stillCurrent = () => currentTransport(transport, connectionEpoch) && state.streamEpoch === epoch && state.selectedId === sessionId && !controller.signal.aborted;
  try {
    await transport.events({ session_id: sessionId, turn_id: turn.id, after_seq: Math.max(0, turn.lastSeq) }, (event) => {
      if (!stillCurrent() || !reduceEvent(turn, event)) return;
      if (isTerminal(turn.status)) {
        if (state.session?.active_turn?.id === turn.id) state.session.active_turn = null;
        state.cancelling = false;
        state.following = 'idle';
        announce(STATUS_LABELS[turn.status] || turn.status);
      }
      queueTurnRender(turn);
      updateControls();
    }, { signal: controller.signal });
    if (!stillCurrent()) return;
    state.following = 'idle';
    state.streamController = null;
    if (!isTerminal(turn.status)) {
      // A resolved stream is not proof of success. Fetch the canonical stored result.
      await loadSession(sessionId);
    } else {
      renderTurn(turn);
      updateControls();
      await loadSessions();
    }
  } catch (error) {
    if (!stillCurrent() || isAbort(error)) return;
    if (isTerminal(turn.status)) {
      state.following = 'idle';
      state.streamController = null;
      renderTurn(turn);
      updateControls();
      await loadSessions();
      return;
    }
    state.following = 'paused';
    state.streamController = null;
    updateControls();
    showNotice(`事件接收中断：${safeError(error)}。远端任务不会因断线而自动停止。`, { error: true, actionLabel: '恢复接收', action: () => loadSession(sessionId) });
    announce('事件接收中断，可以恢复接收或请求停止。');
  }
}

async function cancelTurn() {
  const turn = activeTurn();
  if (!turn || state.cancelling || state.connection !== 'connected') return;
  const transport = state.transport;
  const epoch = state.connectionEpoch;
  const sessionId = state.selectedId;
  const previousStatus = turn.status;
  state.cancelling = true;
  turn.status = 'cancelling';
  renderTurn(turn);
  updateControls();
  try {
    const result = await transport.request('turn_cancel', { session_id: sessionId, turn_id: turn.id });
    if (!currentTransport(transport, epoch) || state.selectedId !== sessionId) return;
    if (isTerminal(result?.status)) await loadSession(sessionId);
    else if (!isTerminal(turn.status)) {
      if (result?.status !== 'cancelling') turn.status = previousStatus;
      announce(result?.status === 'cancelling' ? '停止请求已提交，等待远端确认。' : '停止请求已返回，等待任务状态更新。');
    }
  } catch (error) {
    if (!currentTransport(transport, epoch) || state.selectedId !== sessionId || isAbort(error)) return;
    if (!isTerminal(turn.status)) turn.status = previousStatus;
    showNotice(`停止请求未确认：${safeError(error)}`, { error: true, actionLabel: '读取任务状态', action: () => loadSession(sessionId) });
  } finally {
    if (currentTransport(transport, epoch) && state.selectedId === sessionId) {
      state.cancelling = false;
      renderTurn(turn);
      updateControls();
    }
  }
}

// Keep only safe, public structured tool details; never serialize a whole native event.
function sanitizeValue(value, depth = 0, seen = new WeakSet()) {
  if (depth > 12) return '[嵌套内容已省略]';
  if (value === null || typeof value === 'string' || typeof value === 'boolean') return value;
  if (typeof value === 'number') return Number.isFinite(value) ? value : String(value);
  if (typeof value !== 'object') return undefined;
  if (seen.has(value)) return '[循环引用]';
  seen.add(value);
  if (Array.isArray(value)) return value.map((item) => sanitizeValue(item, depth + 1, seen));
  if (['event', 'type', 'output_kind', 'phase'].some((key) => typeof value[key] === 'string' && PRIVATE_OUTPUT.test(value[key]))) return undefined;
  const output = Object.create(null);
  for (const [key, item] of Object.entries(value)) {
    if (PRIVATE_KEYS.test(key)) continue;
    const safe = sanitizeValue(item, depth + 1, seen);
    if (safe !== undefined) output[key] = safe;
  }
  return output;
}

function detailText(value) {
  // Some native tools encode their structured result as a JSON string.
  if (typeof value === 'string' && /^\s*[\[{]/.test(value)) {
    try { value = JSON.parse(value); } catch { /* Non-JSON tool output stays plain text. */ }
  }
  const safe = sanitizeValue(value);
  if (safe === undefined) return '';
  return typeof safe === 'string' ? safe : JSON.stringify(safe, null, 2);
}

function nativeType(payload) {
  return typeof payload.event_type === 'string' ? payload.event_type : typeof payload.event === 'string' ? payload.event : typeof payload.type === 'string' ? payload.type : '';
}

function reduceEvent(turn, event) {
  if (!event || !Number.isSafeInteger(event.seq) || event.seq < 0 || event.seq <= turn.lastSeq) return false;
  turn.lastSeq = event.seq;
  if (isTerminal(turn.status)) return false;
  const payload = event.payload && typeof event.payload === 'object' ? event.payload : {};
  if (event.kind === 'started') {
    if (!isTerminal(turn.status) && turn.status !== 'cancelling') turn.status = 'running';
  } else if (event.kind === 'step') {
    const type = nativeType(payload);
    const outputKind = typeof payload.output_kind === 'string' ? payload.output_kind : '';
    const phase = typeof payload.phase === 'string' ? payload.phase : '';
    if (payload.text_reset === true) turn.text = '';
    if (PRIVATE_OUTPUT.test(type) || PRIVATE_OUTPUT.test(outputKind) || PRIVATE_OUTPUT.test(phase) || payload.thinking === true || payload.thought === true) return true;
    if ((!outputKind || ['final_text', 'text', 'answer', 'text_delta'].includes(outputKind)) && typeof payload.text_delta === 'string') turn.text += payload.text_delta;
    // Native final_text is a public text snapshot, unlike text_delta.
    if (type === 'model_output' && outputKind === 'final_text' && typeof payload.text === 'string') turn.text = payload.text;
    if (typeof payload.tool_name === 'string' || /^tool(?:[_.-]|$)/i.test(type)) addToolEvent(turn, payload, type);
    else addPhaseEvent(turn, payload, type);
  } else if (isTerminal(event.kind)) {
    turn.status = event.kind;
    // Terminal text is authoritative, including an explicitly empty answer.
    if ((event.kind === 'completed' || event.kind === 'cancelled') && typeof payload.text === 'string') turn.text = payload.text;
    if (typeof payload.error === 'string') turn.error = safeError(payload.error);
    if (event.kind === 'completed') {
      turn.model = labelValue(payload.model);
      turn.elapsed = labelValue(payload.elapsed);
    }
    for (const activity of turn.activities) {
      if (activity.kind === 'tool' && activity.status === 'running') activity.status = event.kind === 'completed' ? 'unconfirmed' : event.kind;
    }
  }
  return true;
}

function addToolEvent(turn, payload, type) {
  const name = typeof payload.tool_name === 'string' && payload.tool_name ? payload.tool_name : typeof payload.name === 'string' ? payload.name : '工具调用';
  const explicitId = [payload.tool_call_id, payload.call_id, payload.tool_id, payload.id].find((value) => typeof value === 'string' || typeof value === 'number');
  const startType = /(?:start|call|use|invoke)/i.test(type);
  const failed = /(?:error|fail)/i.test(type) || (payload.error != null && payload.error !== '') || payload.success === false || payload.status === 'failed';
  const finished = failed || /(?:result|output|end|finish|complete)/i.test(type) || (!startType && payload.result != null) || ['completed', 'done', 'success'].includes(payload.status);
  const starts = startType && !finished;
  let activity = explicitId !== undefined ? turn.toolIndex.get(String(explicitId)) : null;
  if (!activity && !starts) activity = [...turn.activities].reverse().find((item) => item.kind === 'tool' && (item.name === name || name === '工具调用') && item.status === 'running');
  if (!activity) {
    activity = { kind: 'tool', id: `tool-${turn.activities.length}`, name, status: 'running', steps: [] };
    turn.activities.push(activity);
  }
  if (explicitId !== undefined) turn.toolIndex.set(String(explicitId), activity);
  if (name !== '工具调用') activity.name = name;
  activity.status = failed ? 'failed' : finished ? 'completed' : 'running';
  const fields = [];
  for (const [label, keys] of [['参数', ['args', 'arguments', 'input', 'params']], ['详情', ['detail', 'details']], ['结果', ['result', 'output']], ['错误', ['error']]]) {
    for (const key of keys) {
      if (payload[key] === undefined || payload[key] === null) continue;
      const text = detailText(payload[key]);
      if (text) fields.push({ label, text });
      break;
    }
  }
  activity.steps.push({ label: failed ? '调用失败' : finished ? '返回结果' : starts ? '开始调用' : '执行更新', fields });
}

function addPhaseEvent(turn, payload, type) {
  let label = '';
  if (/(?:^|[_.-])retry(?:$|[_.-])/.test(type)) {
    label = '模型请求重试';
    if (Number.isSafeInteger(payload.attempt) && payload.attempt > 0) label += ` · 第 ${payload.attempt} 次`;
  } else if (['model_start', 'model_started', 'model_request', 'model_request_start'].includes(type)) label = '模型请求开始';
  else if (['model_end', 'model_completed', 'model_request_end'].includes(type)) label = '模型请求结束';
  else if (type === 'model_phase' || type === 'phase') {
    const phases = { start: '模型请求开始', tools: '进入工具执行阶段', tool: '进入工具执行阶段', final: '正在整理回答', final_text: '正在整理回答', retry: '模型请求重试', completed: '模型请求结束' };
    label = phases[payload.phase] || '';
  }
  if (label) turn.activities.push({ kind: 'phase', id: `phase-${turn.activities.length}`, label });
}

function appendInline(parent, text) {
  // A deliberately small markdown subset: code and emphasis, no links or raw HTML.
  const pattern = /(`[^`\n]+`|\*\*[^*\n]+\*\*)/g;
  let offset = 0;
  for (const match of text.matchAll(pattern)) {
    parent.append(document.createTextNode(text.slice(offset, match.index)));
    parent.append(element(match[0].startsWith('`') ? 'code' : 'strong', '', match[0].startsWith('`') ? match[0].slice(1, -1) : match[0].slice(2, -2)));
    offset = match.index + match[0].length;
  }
  parent.append(document.createTextNode(text.slice(offset)));
}

function renderSafeText(container, text) {
  const fragment = document.createDocumentFragment();
  const lines = text.split('\n');
  let prose = [];
  let code = null;
  let language = '';
  function flushProse() {
    const value = prose.join('\n');
    prose = [];
    if (!value) return;
    for (const paragraph of value.split(/\n\s*\n/)) {
      if (!paragraph) continue;
      const p = element('p');
      appendInline(p, paragraph);
      fragment.append(p);
    }
  }
  function flushCode() {
    const block = element('div', 'code-block');
    const heading = element('div', 'code-heading');
    heading.append(element('span', '', language || '代码'));
    const value = code.join('\n');
    const copy = element('button', 'text-button', '复制');
    copy.type = 'button';
    copy.setAttribute('aria-label', '复制代码');
    copy.addEventListener('click', () => copyText(value, copy));
    heading.append(copy);
    const pre = element('pre');
    pre.append(element('code', '', value));
    block.append(heading, pre);
    fragment.append(block);
    code = null;
    language = '';
  }
  for (const line of lines) {
    const fence = /^\s{0,3}```([\w.+-]*)\s*$/.exec(line);
    if (fence) {
      if (code !== null) flushCode();
      else { flushProse(); code = []; language = fence[1]; }
    } else if (code !== null) code.push(line);
    else prose.push(line);
  }
  if (code !== null) flushCode();
  flushProse();
  container.replaceChildren(fragment);
}

async function copyText(text, button) {
  try {
    if (!navigator.clipboard?.writeText) throw new Error('当前浏览器不可用');
    await navigator.clipboard.writeText(text);
    if (button.isConnected) button.textContent = '已复制';
    announce('已复制。');
  } catch { announce('复制失败，请手动选择文本复制。'); }
}

function mountTurn(turn) {
  const root = element('article', 'turn');
  root.setAttribute('aria-label', '一轮对话');
  if (turn.userText) {
    const user = element('div', 'user-message');
    user.append(element('p', 'user-text', turn.userText));
    root.append(user);
  }
  const assistant = element('div', 'assistant-message');
  const avatar = element('div', 'assistant-avatar');
  avatar.setAttribute('aria-hidden', 'true');
  avatar.append(icon('code'));
  const body = element('div', 'assistant-body');
  const heading = element('div', 'assistant-header');
  const meta = element('span', 'assistant-meta');
  heading.append(element('span', 'assistant-name', 'Agent'), meta);
  const tools = element('details', 'tool-group');
  const toolsSummary = element('summary');
  const toolsLabel = element('span', 'tool-group-label');
  toolsSummary.append(icon('chevron', 'chevron'), icon('code'), toolsLabel);
  const activities = element('div', 'tool-events');
  tools.append(toolsSummary, activities);
  const content = element('div', 'assistant-content');
  const placeholder = element('div', 'assistant-placeholder');
  const error = element('p', 'turn-error');
  const footer = element('div', 'turn-footer');
  const footerLabel = element('span');
  const copy = element('button', 'icon-button');
  copy.type = 'button';
  copy.setAttribute('aria-label', '复制 Agent 回答');
  copy.title = '复制回答';
  copy.append(icon('copy'));
  copy.addEventListener('click', async () => {
    try {
      await navigator.clipboard.writeText(turn.text);
      announce('回答已复制。');
    } catch { announce('复制失败，请手动选择文本复制。'); }
  });
  footer.append(footerLabel, copy);
  body.append(heading, tools, content, placeholder, error, footer);
  assistant.append(avatar, body);
  root.append(assistant);
  turn.refs = { root, meta, tools, toolsLabel, activities, content, placeholder, error, footer, footerLabel, copy, activityNodes: new Map(), renderedText: null };
  $('messages').append(root);
  renderTurn(turn);
}

function renderActivities(turn) {
  const refs = turn.refs;
  refs.tools.hidden = turn.activities.length === 0;
  const toolCount = turn.activities.filter((item) => item.kind === 'tool').length;
  refs.toolsLabel.textContent = toolCount ? `工具活动 · ${toolCount} 次调用` : `执行活动 · ${turn.activities.length} 条`;
  for (const activity of turn.activities) {
    let item = refs.activityNodes.get(activity.id);
    if (!item) {
      if (activity.kind === 'phase') {
        const root = element('div', 'phase-event');
        root.append(icon('node'), element('span', '', activity.label));
        refs.activities.append(root);
        refs.activityNodes.set(activity.id, { root });
        continue;
      }
      const root = element('details', 'tool-event');
      const summary = element('summary');
      const name = element('span', 'tool-name');
      const status = element('span', 'tool-state');
      summary.append(icon('chevron', 'chevron'), name, status);
      const details = element('div', 'tool-details');
      root.append(summary, details);
      refs.activities.append(root);
      item = { root, name, status, details, stepCount: 0 };
      refs.activityNodes.set(activity.id, item);
    }
    if (activity.kind === 'phase') continue;
    item.name.textContent = activity.name;
    item.status.className = `tool-state ${activity.status}`;
    item.status.textContent = { running: '执行中', completed: '已返回', failed: '失败', cancelled: '已停止', interrupted: '已中断', unconfirmed: '结束未确认' }[activity.status] || '结束未确认';
    while (item.stepCount < activity.steps.length) {
      const step = activity.steps[item.stepCount++];
      item.details.append(element('p', 'tool-detail-label', step.label));
      for (const field of step.fields) {
        item.details.append(element('p', 'tool-detail-label', field.label), element('pre', '', field.text));
      }
    }
  }
}

function renderTurn(turn) {
  if (!turn.refs?.root.isConnected) return;
  const pinned = isNearBottom();
  const refs = turn.refs;
  if (refs.renderedText !== turn.text) {
    renderSafeText(refs.content, turn.text);
    refs.renderedText = turn.text;
  }
  refs.meta.textContent = turn.model || '';
  refs.placeholder.hidden = !!turn.text || isTerminal(turn.status);
  refs.placeholder.replaceChildren();
  if (!refs.placeholder.hidden) {
    if (state.following !== 'paused') refs.placeholder.append(element('span', 'spinner'));
    refs.placeholder.append(element('span', '', turn.status === 'cancelling' ? '等待停止确认…' : '等待 Agent 的回答…'));
  }
  refs.error.hidden = !turn.error;
  refs.error.textContent = turn.error;
  refs.footerLabel.textContent = `${STATUS_LABELS[turn.status] || '正在执行'}${turn.elapsed ? ` · 耗时 ${turn.elapsed}` : ''}`;
  refs.footer.hidden = !isTerminal(turn.status);
  refs.copy.hidden = !turn.text;
  renderActivities(turn);
  if (pinned) scrollToLatest();
}

function queueTurnRender(turn) {
  if (turn.renderQueued) return;
  turn.renderQueued = true;
  requestAnimationFrame(() => { turn.renderQueued = false; renderTurn(turn); });
}
function isNearBottom() {
  const scroll = $('chat-scroll');
  return scroll.scrollHeight - scroll.scrollTop - scroll.clientHeight < 100;
}
function scrollToLatest() {
  $('chat-scroll').scrollTop = $('chat-scroll').scrollHeight;
  $('jump-latest').hidden = true;
}
function autoSizeInput() {
  const input = $('message-input');
  input.style.height = 'auto';
  input.style.height = `${Math.min(input.scrollHeight, matchMedia('(max-width: 720px)').matches ? 160 : 220)}px`;
}

function openSessionAction(mode, session) {
  if (state.sending || state.creating) return;
  state.action = { mode, session };
  state.actionBusy = false;
  const deleting = mode === 'delete';
  $('session-dialog-title').textContent = deleting ? '删除这个会话？' : '重命名会话';
  $('session-action-description').textContent = deleting ? `「${session.title}」及其远端历史记录将被删除，无法撤销。${session.active_turn && !isTerminal(session.active_turn.status) ? '此会话仍有任务运行，删除结果以远端节点为准。' : ''}` : '让会话更容易在列表中找到。';
  $('session-title-field').hidden = deleting;
  $('session-title-input').disabled = deleting;
  $('session-title-input').value = session.title;
  $('session-action-confirm').textContent = deleting ? '删除会话' : '保存名称';
  $('session-action-confirm').className = `primary-button${deleting ? ' danger' : ''}`;
  $('session-action-confirm').disabled = false;
  $('session-action-error').hidden = true;
  closeSidebar();
  $('session-dialog').showModal();
  if (!deleting) { $('session-title-input').focus(); $('session-title-input').select(); }
  else $('session-action-cancel').focus();
}

function closeSessionAction() {
  if (state.actionBusy) return;
  $('session-dialog').close();
  state.action = null;
}

async function submitSessionAction(event) {
  event.preventDefault();
  if (!state.action || state.actionBusy || state.connection !== 'connected') return;
  const { mode, session } = state.action;
  const title = $('session-title-input').value.trim();
  if (mode === 'rename' && !title) {
    $('session-action-error').textContent = '请输入会话名称。';
    $('session-action-error').hidden = false;
    return;
  }
  const transport = state.transport;
  const epoch = state.connectionEpoch;
  state.actionBusy = true;
  $('session-action-confirm').disabled = true;
  $('session-action-confirm').textContent = mode === 'delete' ? '删除中…' : '保存中…';
  $('session-action-error').hidden = true;
  try {
    const result = await transport.request(mode === 'delete' ? 'session_delete' : 'session_rename', mode === 'delete' ? { session_id: session.id } : { session_id: session.id, title });
    if (!currentTransport(transport, epoch)) return;
    state.listController?.abort();
    state.listLoading = false;
    state.listError = '';
    if (mode === 'delete') {
      if (result?.deleted !== true) throw new Error('节点尚未确认删除。');
      state.sessions = state.sessions.filter((item) => item.id !== session.id);
      if (state.selectedId === session.id) {
        state.sessionEpoch += 1;
        state.sessionController?.abort();
        abortFollowing();
        state.selectedId = null;
        state.session = null;
        state.turns = [];
        state.loading = false;
        state.cancelling = false;
        state.uncertainSend = false;
        $('messages').replaceChildren();
        $('message-input').value = '';
        $('conversation-title').textContent = '新会话';
        rememberSession(null);
        autoSizeInput();
      }
      announce('会话已删除。');
    } else {
      const renamed = normalizeSession(result?.session);
      upsertSession(renamed);
      if (state.selectedId === renamed.id) {
        state.session = renamed;
        $('conversation-title').textContent = renamed.title;
      }
      announce('会话名称已更新。');
    }
    state.actionBusy = false;
    closeSessionAction();
    renderSessions();
    updateWelcome();
    updateControls();
    if (mode === 'delete' && !state.selectedId && state.sessions.length) await loadSession(state.sessions[0].id);
  } catch (error) {
    if (!currentTransport(transport, epoch) || isAbort(error)) return;
    $('session-action-error').textContent = safeError(error);
    $('session-action-error').hidden = false;
  } finally {
    state.actionBusy = false;
    $('session-action-confirm').disabled = false;
    $('session-action-confirm').textContent = mode === 'delete' ? '删除会话' : '保存名称';
  }
}

function openSidebar() {
  document.body.classList.add('sidebar-open');
  $('sidebar-backdrop').hidden = false;
  $('toggle-sidebar').setAttribute('aria-expanded', 'true');
  if (matchMedia('(max-width: 720px)').matches) {
    $('sidebar').inert = false;
    $('new-session').disabled ? $('close-sidebar').focus() : $('new-session').focus();
  }
}
function closeSidebar() {
  const wasOpen = document.body.classList.contains('sidebar-open');
  document.body.classList.remove('sidebar-open');
  $('sidebar-backdrop').hidden = true;
  $('toggle-sidebar').setAttribute('aria-expanded', 'false');
  if (matchMedia('(max-width: 720px)').matches) {
    if (wasOpen && $('sidebar').contains(document.activeElement)) $('toggle-sidebar').focus();
    $('sidebar').inert = true;
  }
}

function bindEvents() {
  $('open-settings').addEventListener('click', openSettings);
  $('connection-status').addEventListener('click', openSettings);
  $('welcome-connect').addEventListener('click', openSettings);
  $('settings-form').addEventListener('submit', connect);
  $('close-settings').addEventListener('click', closeSettings);
  $('settings-cancel').addEventListener('click', closeSettings);
  $('settings-dialog').addEventListener('cancel', (event) => { event.preventDefault(); closeSettings(); });
  $('disconnect').addEventListener('click', () => { disconnect(); $('settings-dialog').close(); });
  $('toggle-token').addEventListener('click', () => {
    const show = $('web-token').type === 'password';
    $('web-token').type = show ? 'text' : 'password';
    $('toggle-token').textContent = show ? '隐藏' : '显示';
    $('toggle-token').setAttribute('aria-label', show ? '隐藏 Web Token' : '显示 Web Token');
    $('toggle-token').setAttribute('aria-pressed', String(show));
  });
  $('new-session').addEventListener('click', newSession);
  document.querySelector('.brand').addEventListener('click', (event) => { event.preventDefault(); state.connection === 'connected' ? newSession() : openSettings(); });
  $('refresh-sessions').addEventListener('click', () => loadSessions({ select: !state.selectedId }));
  $('session-search').addEventListener('input', renderSessions);
  $('composer').addEventListener('submit', sendMessage);
  $('message-input').addEventListener('input', () => { autoSizeInput(); updateControls(); });
  $('message-input').addEventListener('keydown', (event) => {
    if (event.key === 'Enter' && !event.shiftKey && !event.isComposing && event.keyCode !== 229) {
      event.preventDefault();
      sendMessage();
    }
  });
  $('stop-turn').addEventListener('click', cancelTurn);
  $('jump-latest').addEventListener('click', scrollToLatest);
  $('chat-scroll').addEventListener('scroll', () => { $('jump-latest').hidden = isNearBottom() || !state.turns.length; }, { passive: true });
  document.querySelectorAll('.suggestion').forEach((button) => button.addEventListener('click', () => {
    if (state.connection !== 'connected') { openSettings(); return; }
    if ($('message-input').disabled) return;
    $('message-input').value = button.dataset.prompt;
    autoSizeInput();
    updateControls();
    $('message-input').focus();
  }));
  $('notice-action').addEventListener('click', () => state.noticeAction?.());
  $('dismiss-notice').addEventListener('click', clearNotice);
  $('session-action-form').addEventListener('submit', submitSessionAction);
  $('session-action-cancel').addEventListener('click', closeSessionAction);
  $('close-session-dialog').addEventListener('click', closeSessionAction);
  $('session-dialog').addEventListener('cancel', (event) => { event.preventDefault(); closeSessionAction(); });
  $('toggle-sidebar').addEventListener('click', openSidebar);
  $('close-sidebar').addEventListener('click', closeSidebar);
  $('sidebar-backdrop').addEventListener('click', closeSidebar);
  document.addEventListener('keydown', (event) => {
    if (!document.body.classList.contains('sidebar-open')) return;
    if (event.key === 'Escape') { event.preventDefault(); closeSidebar(); $('toggle-sidebar').focus(); }
    if (event.key === 'Tab' && matchMedia('(max-width: 720px)').matches) {
      const focusable = [...$('sidebar').querySelectorAll('button:not(:disabled), a[href], input:not(:disabled)')].filter((node) => node.getClientRects().length);
      const first = focusable[0];
      const last = focusable.at(-1);
      if (event.shiftKey && document.activeElement === first) { event.preventDefault(); last?.focus(); }
      else if (!event.shiftKey && document.activeElement === last) { event.preventDefault(); first?.focus(); }
    }
  });
  const mobile = matchMedia('(max-width: 720px)');
  mobile.addEventListener('change', () => { closeSidebar(); $('sidebar').inert = mobile.matches; autoSizeInput(); });
  $('sidebar').inert = mobile.matches;
  window.addEventListener('hashchange', () => {
    const id = storedSessionId();
    if (id && id !== state.selectedId && state.connection === 'connected') loadSession(id);
  });
  // Local stream cancellation on page exit does not send turn_cancel to the remote agent.
  window.addEventListener('pagehide', () => {
    state.connectionEpoch += 1;
    state.transport?.close();
    state.transport = null;
    state.token = '';
    $('web-token').value = '';
  });
  window.addEventListener('pageshow', (event) => {
    if (event.persisted) {
      disconnect();
      showNotice('页面已恢复。请重新输入 Web Token 连接节点，读取远端会话。', { actionLabel: '连接节点', action: openSettings });
    }
  });
}

$('boot-notice').hidden = true;
bindEvents();
renderSessions();
updateConnection();
autoSizeInput();
