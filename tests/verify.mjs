import assert from 'node:assert/strict';
import { test } from 'node:test';
import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { readFileSync, existsSync } from 'node:fs';
import { countTurns, DEFAULTS, foldSurfaceRows, isTurnLimitFailure, needsCompaction, resolveSettings, selectRegion } from '../policy.js';
import { createGuardController, visibleRows } from '../guard.js';
import { makeProjection, apply } from '../index.js';
const hostRequire = createRequire(pathToFileURL(join(process.env.DSH_INSTALL_DIR, 'package.json')));
const hostImport = name => import(pathToFileURL(hostRequire.resolve(name)).href);
const { Session } = await hostImport('@deepseek-ai/dsh-session');
const { BasicCompactionEngine } = await hostImport('@deepseek-ai/dsh-compaction-basic');
const { Context } = await hostImport('@deepseek-ai/cordis');
const cfg = resolveSettings();
const log = { info() {}, warn() {} };
let nextId = 0;
function message(role, text = 'Task context and progress. '.repeat(40), extra = {}) {
  return { id: `test-${nextId++}`, role, content: text === null ? [] : [{ type: 'text', text }], source: role === 'assistant' ? { kind: 'model', provider: 'xingchi', model: 'test' } : role === 'system' ? { kind: 'system-prompt' } : role === 'tool' ? { kind: 'tool', callId: extra.toolCallId } : { kind: 'user' }, ...extra };
}
function event(role, seq, text, extra = {}) {
  const msg = message(role, text, extra);
  const type = role === 'tool' ? 'tool/result' : `${role}/message`;
  return { seq, type, data: role === 'user' ? msg : { message: msg, ...(role === 'assistant' ? { turn: 1, step: seq, stream: [] } : {}) }, surfaceOp: 'append' };
}
function rowsForEvents(events) { return events.reduce(foldSurfaceRows, { rows: [] }).rows; }
function synthetic(modelCount, userEvery = 0, tools = false) {
  const events = [event('system', 0, null), event('user', 1)];
  let seq = 2;
  for (let i = 0; i < modelCount; i++) {
    if (userEvery && i > 0 && i % userEvery === 0) events.push(event('user', seq++));
    if (tools) {
      const call = `call-${i}`;
      const a = event('assistant', seq++);
      a.data.message.content.push({ type: 'tool-call', id: call, name: 'read', arguments: '{}' });
      events.push(a, event('tool', seq++, undefined, { toolCallId: call }));
    } else events.push(event('assistant', seq++));
  }
  events.push(event('user', seq++));
  return rowsForEvents(events);
}
function setupNative(modelCount, { userEvery = 20, tools = true, failSummary = false, mutate = false, tiny = false, delayed = false } = {}) {
  const session = Session.create(randomUUID());
  const appendMessage = msg => session.append(msg.role === 'tool' ? 'tool/result' : `${msg.role}/message`, msg.role === 'user' ? msg : { message: msg, ...(msg.role === 'assistant' ? { turn: 1, step: 1, stream: [] } : {}) }, { surfaceOp: 'append' });
  appendMessage(message('system', null));
  session.append('request/header', { reason: 'initial', header: { config: { provider: 'xingchi', model: 'test', maxTokens: 4096 } } });
  session.append('turn/start', { turn: 1 });
  appendMessage(message('user', tiny ? '好' : undefined));
  for (let i = 0; i < modelCount; i++) {
    if (userEvery && i > 0 && i % userEvery === 0) appendMessage(message('user', tiny ? '继续' : undefined));
    const a = message('assistant', tiny ? '好' : undefined);
    if (tools) a.content.push({ type: 'tool-call', id: `k-${i}`, name: 'read', arguments: '{}' });
    appendMessage(a);
    if (tools) appendMessage(message('tool', undefined, { toolCallId: `k-${i}` }));
  }
  appendMessage(message('user', tiny ? '继续' : undefined));
  const readRows = () => visibleRows(session, rowsForEvents(session.snapshotEvents()));
  const calls = [];
  let flushes = 0;
  let release;
  const estimateMessage = msg => Math.ceil(JSON.stringify(msg.content).length / 4) + 4;
  const meter = {
    estimateMessage,
    measure: current => {
      const map = new Map(current.snapshotEvents().filter(e => e.surfaceOp).map(e => [e.seq, e]));
      const nodes = current.surface.nodes.map(seq => {
        const msg = current.deriveEventMessage(map.get(seq));
        const tokens = msg ? estimateMessage(msg) : 0;
        return { seq, tokens, heuristicTokens: tokens };
      });
      return { logRevision: current.seq, nodes, totalTokens: nodes.reduce((a, n) => a + n.tokens, 0), surfaceTokens: nodes.reduce((a, n) => a + n.tokens, 0), surfaceDeltaTokens: 0, baseline: { kind: 'none', tokens: 0 } };
    },
  };
  const native = Object.create(BasicCompactionEngine.prototype);
  Object.defineProperty(native, 'ctx', { value: { tokenMeter: meter, waterfall: () => false } });
  native.summarize = async (input, owner, signal) => {
    signal.throwIfAborted();
    calls.push(input.messages);
    if (delayed) await new Promise((resolve, reject) => { release = resolve; signal.addEventListener('abort', () => reject(signal.reason), { once: true }); });
    signal.throwIfAborted();
    if (failSummary) throw new Error('simulated unavailable summarizer');
    if (mutate) appendMessage(message('user', 'concurrent context'));
    const summary = [{ type: 'text', text: tiny ? 'too large '.repeat(300) : 'Task, constraints, completed work and next action preserved.' }];
    return { summary, provider: 'xingchi', model: 'test', rawOutput: summary, llmStreamCall: true };
  };
  const agent = { session, options: { provider: 'xingchi', model: 'test' }, model: { current: () => ({ provider: 'xingchi', model: 'test' }) } };
  const controller = createGuardController({ config: cfg, rowsFor: readRows, servicesFor: () => ({ compaction: native, sessions: { flush: async () => { flushes++; } } }), logger: log });
  const payload = { agent, signal: new AbortController().signal, messages: [], modelSelection: { provider: 'xingchi', model: 'test' }, turn: 1, step: 1 };
  return { session, appendMessage, readRows, calls, native, agent, controller, payload, flushes: () => flushes, release: () => release?.() };
}

test('defaults leave headroom and reject unsafe or unknown settings', () => {
  assert.equal(cfg.modelTrigger, 80);
  assert.equal(cfg.batchUser, 10);
  for (const input of [{ modelTrigger: 100 }, { batchModel: 100 }, { retainModel: 90 }, { maxBatches: 100 }, { providers: [] }, { typo: true }]) assert.throws(() => resolveSettings(input));
  assert.equal(needsCompaction({ model: 79, user: 1 }, cfg), false);
  assert.equal(needsCompaction({ model: 80, user: 1 }, cfg), true);
  assert.equal(needsCompaction({ model: 1, user: 14 }, cfg, 2), true);
});

test('counts model tool calls and all historical providers, but excludes tools and empty nodes', () => {
  const events = [event('system', 0, null), event('developer', 1, null), event('assistant', 2, null), event('user', 3), event('assistant', 4)];
  events[4].data.message.source.provider = 'different';
  assert.deepEqual(countTurns(rowsForEvents(events)), { model: 1, user: 1 });
  assert.equal(countTurns(synthetic(80, 0, true)).model, 80);
});

test('region keeps the protected head and complete tool units inside bounded chunks', () => {
  const rows = synthetic(110, 20, true);
  const region = selectRegion(rows, cfg);
  assert.ok(region);
  const start = rows.findIndex(r => r.seq === region.start);
  const end = rows.findIndex(r => r.seq === region.end);
  assert.equal(start, 1);
  assert.ok(region.model <= 60 && region.user <= 10);
  const selected = rows.slice(start, end + 1);
  assert.ok(['tool', 'user', 'developer'].includes(selected.at(-1).role));
  assert.deepEqual(selected.flatMap(r => r.calls).sort(), selected.filter(r => r.role === 'tool').map(r => r.result).sort());
  assert.equal(rows.at(-1).role, 'user');
  assert.ok(end < rows.length - 1);
});

test('projection replacements preserve positional order with non-monotone seqs and ignore log-only events', () => {
  let state = { rows: rowsForEvents([event('system', 0, null), event('user', 1), event('assistant', 2), event('user', 3)]) };
  const original = state;
  assert.equal(foldSurfaceRows(state, { type: 'turn/start' }), original);
  const replacement = event('user', 100);
  replacement.surfaceOp = { op: 'replace', startSeq: 1, endSeq: 2 };
  state = foldSurfaceRows(state, replacement);
  assert.deepEqual(state.rows.map(r => r.seq), [0, 100, 3]);
  assert.equal(makeProjection().stateSchema.safeParse(state).success, true);
  assert.throws(() => foldSurfaceRows(state, { ...replacement, seq: 101, surfaceOp: { op: 'replace', startSeq: 1, endSeq: 2 } }));
});

test('failure match requires exact upstream marker rather than generic errors', () => {
  assert.ok(isTurnLimitFailure({ message: 'API 400 {"code":"session_turn_limit_exceeded"}' }));
  for (const failure of [{ code: 'RATE_LIMIT', status: 429 }, { status: 400, message: 'bad request' }, { code: 'CONTEXT_WINDOW_EXCEEDED' }, { message: 'not_session_turn_limit_exceeded_x' }]) assert.equal(isTurnLimitFailure(failure), false);
});

test('native long backlog compacts in bounded batches, flushes, preserves tools and replays identically', async () => {
  const env = setupNative(180, { userEvery: 9 });
  const beforeLog = env.session.seq;
  const lastId = env.session.deriveMessages().at(-1).id;
  const decision = { kind: 'enter', messages: [], startsRequestSeries: true };
  assert.equal(await env.controller.preStep(env.payload, async () => decision), decision);
  assert.ok(env.calls.length >= 2);
  for (const messages of env.calls) {
    assert.ok(messages.filter(m => m.role === 'assistant').length <= 60);
    assert.ok(messages.filter(m => m.role === 'user').length + 1 <= 11);
  }
  const after = countTurns(env.readRows());
  assert.ok(after.model < 80 && after.user + 1 < 16);
  assert.equal(env.flushes(), env.calls.length);
  assert.ok(env.session.seq > beforeLog);
  assert.equal(env.session.deriveMessages().at(-1).id, lastId);
  assert.equal(env.session.deriveMessages().filter(m => m.role === 'system').length, 0);
  const events = env.session.snapshotEvents();
  assert.equal(events.filter(e => e.type === 'compaction/start').length, env.calls.length);
  assert.equal(events.filter(e => e.type === 'compaction/summary').length, env.calls.length);
  assert.equal(events.filter(e => e.type === 'compaction/end').length, env.calls.length);
  assert.ok(events.filter(e => e.type === 'assistant/message').length >= 180);
  const replay = Session.create(randomUUID(), events);
  assert.deepEqual(replay.deriveMessages(), env.session.deriveMessages());
  assert.ok(env.session.surface.nodes.some((seq, i, arr) => i > 0 && seq < arr[i - 1]));
});

test('native backend runs at 80 replies without token pressure and leaves final decision intact', async () => {
  const env = setupNative(80);
  const decision = { kind: 'enter', messages: [], startsRequestSeries: true };
  await env.controller.preStep(env.payload, async () => {
    assert.ok(countTurns(env.readRows()).model < 80);
    return decision;
  });
  assert.equal(env.calls.length, 1);
});

test('pending messages reserve room and user threshold alone triggers', async () => {
  const env = setupNative(15, { userEvery: 1, tools: false });
  assert.ok(countTurns(env.readRows()).user >= 16);
  await env.controller.preStep({ ...env.payload, messages: [message('user', 'pending')] }, async () => ({ kind: 'enter', messages: [message('user', 'admitted')] }));
  assert.ok(env.calls.length > 0);
  assert.ok(countTurns(env.readRows()).user + 2 < 16);
});

test('specific upstream error gets one retry only after committed native reduction', async () => {
  const env = setupNative(45);
  const payload = { ...env.payload, provider: 'xingchi', failure: { status: 400, code: 'API_ERROR', message: 'session_turn_limit_exceeded' } };
  let delegated = 0;
  const next = async () => { delegated++; return undefined; };
  assert.deepEqual(await env.controller.requestError(payload, next), { kind: 'retry' });
  assert.equal(delegated, 0);
  assert.equal(await env.controller.requestError(payload, next), undefined);
  assert.equal(delegated, 1);
  assert.equal(env.flushes(), 1);
});

test('different route and ordinary 400 do not mutate or request a summary', async () => {
  const env = setupNative(90);
  const revision = env.session.seq;
  const decision = { kind: 'enter', messages: [] };
  assert.equal(await env.controller.preStep({ ...env.payload, modelSelection: { provider: 'other' } }, async () => decision), decision);
  let delegated = 0;
  await env.controller.requestError({ ...env.payload, provider: 'xingchi', failure: { status: 400, message: 'invalid model' } }, async () => { delegated++; });
  assert.equal(delegated, 1);
  assert.equal(env.calls.length, 0);
  assert.equal(env.session.seq, revision);
});

test('failed summaries preserve surface and close the native failure bracket', async () => {
  const env = setupNative(90, { failSummary: true });
  const before = env.session.deriveMessages();
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })), error => error.code === 'SUMMARY_FAILED');
  assert.deepEqual(env.session.deriveMessages(), before);
  const events = env.session.snapshotEvents();
  assert.equal(events.filter(e => e.type === 'compaction/start').length, 1);
  assert.equal(events.filter(e => e.type === 'compaction/end' && e.data.error).length, 1);
  assert.equal(events.filter(e => e.type === 'compaction/summary').length, 0);
});

test('a non-shrinking short-history summary is refused without silent deletion', async () => {
  const env = setupNative(16, { userEvery: 1, tools: false, tiny: true });
  const before = env.session.deriveMessages();
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })), error => error.code === 'SUMMARY_FAILED');
  assert.deepEqual(env.session.deriveMessages(), before);
});

test('concurrent surface changes are retained and the prepared summary cannot replace them', async () => {
  const env = setupNative(90, { mutate: true });
  const originalIds = env.session.deriveMessages().map(m => m.id);
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })));
  assert.deepEqual(env.session.deriveMessages().slice(0, originalIds.length).map(m => m.id), originalIds);
  assert.equal(env.session.deriveMessages().at(-1).content[0].text, 'concurrent context');
});

test('cancellation during summarization closes the bracket and never retries', async () => {
  const env = setupNative(90, { delayed: true });
  const abort = new AbortController();
  const before = env.session.deriveMessages();
  const pending = env.controller.preStep({ ...env.payload, signal: abort.signal }, async () => ({ kind: 'enter', messages: [] }));
  await Promise.resolve();
  abort.abort(new Error('test stop'));
  await assert.rejects(pending, /test stop/);
  assert.deepEqual(env.session.deriveMessages(), before);
  const events = env.session.snapshotEvents();
  assert.equal(events.filter(e => e.type === 'compaction/start').length, events.filter(e => e.type === 'compaction/end').length);
});

test('an indivisible oversized tool unit yields no unsafe region', () => {
  const rows = synthetic(90, 0, true);
  const rewritten = rows.map(row => ({ ...row, calls: [], result: null }));
  // One tool result answers the first call only at the end: no balanced internal cut.
  const first = rewritten.find(row => row.role === 'assistant');
  first.calls = ['long'];
  for (const row of rewritten) if (row.role === 'tool') row.role = 'developer';
  const end = rewritten.at(-1);
  end.role = 'tool'; end.result = 'long';
  assert.equal(selectRegion(rewritten, cfg), null);
});

test('actual Cordis activation registers truthful status, attaches agents and cleans up', async () => {
  const ctx = new Context();
  const env = setupNative(10);
  env.agent.ctx = new Context();
  const logs = [];
  const commands = [];
  ctx.provide('agents', { list: () => [env.agent] });
  ctx.provide('agentPresets', { serviceFor: () => env.native });
  ctx.provide('sessionProjections', { register: async () => ({ stateOf: session => ({ rows: rowsForEvents(session.snapshotEvents()) }) }) });
  ctx.provide('commands', { register: definition => { commands.push(definition); return () => { commands.splice(commands.indexOf(definition), 1); }; } });
  const fiber = await ctx.plugin({ name: 'turn-guard-test', apply, inject: ['agents', 'sessionProjections'] }, {});
  assert.equal(fiber.state, 2);
  assert.equal(commands.length, 1);
  const status = await commands[0].handler({ agent: env.agent });
  assert.match(status.text, /自动摘要保护已就绪/);
  env.agent.model.current = () => ({ provider: 'other', model: 'test' });
  assert.match((await commands[0].handler({ agent: env.agent })).text, /本会话未启用轮数保护/);
  env.agent.model.current = () => ({ provider: 'xingchi', model: 'test' });
  ctx.get('agentPresets').serviceFor = () => undefined;
  assert.match((await commands[0].handler({ agent: env.agent })).text, /当前无法执行自动摘要/);
  await fiber.dispose();
});

test('manifest, localized resources, host schema and icon are complete without install scripts', () => {
  const root = fileURLToPath(new URL('../', import.meta.url));
  const manifest = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
  assert.equal(manifest.engines.dsh, '0.2.2-rc.5');
  assert.equal(manifest.scripts, undefined);
  for (const file of ['index.js', 'guard.js', 'policy.js', 'cordis.patch.yml', 'README.md', 'locale/en.json', 'locale/zh.json', 'icon.svg']) assert.ok(existsSync(join(root, file)));
  for (const lang of ['en', 'zh']) {
    const meta = JSON.parse(readFileSync(join(root, `locale/${lang}.json`), 'utf8')).meta;
    assert.ok(meta.title.length > 3 && meta.description.includes('/turnguard'));
    assert.equal(meta.detail, undefined);
  }
  const svg = readFileSync(join(root, 'icon.svg'), 'utf8');
  assert.match(svg, /viewBox="0 0 36 36"/);
  assert.doesNotMatch(svg, /<script|<image|<foreignObject|<text|onload=/i);
  console.log('Verified installed runtime:', process.versions.node, process.versions.electron);
});
