import assert from 'node:assert/strict';
import { test } from 'node:test';
import { randomUUID } from 'node:crypto';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL, fileURLToPath } from 'node:url';
import { readFileSync, existsSync } from 'node:fs';
import { countTurns, DEFAULTS, foldSurfaceRows, isTurnLimitFailure, matchesProvider, needsCompaction, resolveSettings, selectRegion } from '../policy.js';
import { createGuardController, isTransientSummaryFailure, visibleRows } from '../guard.js';
import { summarizeCheckpoint } from '../checkpoint.js';
import { makeProjection, apply } from '../index.js';
const hostRequire = createRequire(pathToFileURL(join(process.env.DSH_INSTALL_DIR, 'package.json')));
const hostImport = name => import(pathToFileURL(hostRequire.resolve(name)).href);
const { Session } = await hostImport('@deepseek-ai/dsh-session');
const { BasicCompactionEngine } = await hostImport('@deepseek-ai/dsh-compaction-basic');
const { Context } = await hostImport('@deepseek-ai/cordis');
await import('./responses.mjs');
await import('./restore-dependencies.mjs');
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
function contentChars(messages) { return messages.reduce((total, msg) => total + JSON.stringify(msg.content).length, 0); }
function assertToolPairs(messages) {
  const calls = messages.filter(msg => msg.role === 'assistant').flatMap(msg => msg.content.filter(block => block.type === 'tool-call').map(block => block.id));
  const results = messages.filter(msg => msg.role === 'tool').map(msg => msg.toolCallId);
  assert.equal(new Set(calls).size, calls.length);
  assert.deepEqual(calls.sort(), results.sort());
}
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
function setupNative(modelCount, { userEvery = 20, tools = true, toolText, failSummary = false, mutate = false, tiny = false, delayed = false, config = cfg, summarizeHook, flushHook } = {}) {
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
    if (tools) appendMessage(message('tool', toolText, { toolCallId: `k-${i}` }));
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
    if (summarizeHook) {
      const custom = await summarizeHook({ input, agent: owner, signal, attempt: calls.length, session, appendMessage });
      if (custom !== undefined) return custom;
    }
    if (delayed) await new Promise((resolve, reject) => { release = resolve; signal.addEventListener('abort', () => reject(signal.reason), { once: true }); });
    signal.throwIfAborted();
    if (failSummary) throw new Error('simulated unavailable summarizer');
    if (mutate) appendMessage(message('user', 'concurrent context'));
    const summary = [{ type: 'text', text: tiny ? 'too large '.repeat(300) : 'Task, constraints, completed work and next action preserved.' }];
    return { summary, provider: 'xingchi', model: 'test', rawOutput: summary, llmStreamCall: true };
  };
  const agent = { session, options: { provider: 'xingchi', model: 'test' }, model: { current: () => ({ provider: 'xingchi', model: 'test' }) } };
  const controller = createGuardController({ config, rowsFor: readRows, servicesFor: () => ({ compaction: native, sessions: { flush: async () => { flushes++; if (flushHook) await flushHook({ session, attempt: flushes }); } } }), logger: log });
  const payload = { agent, signal: new AbortController().signal, messages: [], modelSelection: { provider: 'xingchi', model: 'test' }, turn: 1, step: 1 };
  return { session, appendMessage, readRows, calls, native, agent, controller, payload, flushes: () => flushes, release: () => release?.() };
}

test('defaults leave headroom and reject unsafe or unknown settings', () => {
  assert.equal(cfg.modelTrigger, 80);
  assert.equal(cfg.batchModel, 20);
  assert.equal(cfg.batchUser, 4);
  assert.equal(cfg.batchChars, 96_000);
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
  assert.ok(region.model <= 20 && region.user <= 4);
  const selected = rows.slice(start, end + 1);
  assert.ok(['tool', 'user', 'developer'].includes(selected.at(-1).role));
  assert.deepEqual(selected.flatMap(r => r.calls).sort(), selected.filter(r => r.role === 'tool').map(r => r.result).sort());
  assert.equal(rows.at(-1).role, 'user');
  assert.ok(end < rows.length - 1);
});

test('visible rows price serialized content without adding transcript text to the projection', () => {
  const toolText = '工具结果 "quoted" \\ path\n'.repeat(50);
  const env = setupNative(2, { toolText });
  const projected = rowsForEvents(env.session.snapshotEvents());
  const messages = new Map(env.session.deriveMessages().map(msg => [msg.id, msg]));
  for (const row of visibleRows(env.session, projected)) {
    const msg = messages.get(row.id);
    assert.equal(row.chars, msg ? JSON.stringify(msg.content).length : 0);
  }
  assert.ok(projected.every(row => !Object.hasOwn(row, 'chars') && !Object.hasOwn(row, 'text') && !Object.hasOwn(row, 'content')));
  const tool = env.readRows().find(row => row.role === 'tool');
  assert.ok(tool.chars > toolText.length, 'serialized escaping and block structure contribute to the budget');
});

test('large tool results reduce the selected region while preserving complete call/result groups', () => {
  const env = setupNative(80, { toolText: '工具输出'.repeat(6000) });
  const rows = env.readRows();
  const region = selectRegion(rows, cfg);
  const wider = selectRegion(rows, resolveSettings({ batchChars: 1_000_000 }));
  assert.ok(region && wider);
  assert.ok(region.model > 0 && region.model < wider.model);
  assert.ok(region.chars <= cfg.batchChars);
  const start = rows.findIndex(row => row.seq === region.start);
  const end = rows.findIndex(row => row.seq === region.end);
  const selectedIds = new Set(rows.slice(start, end + 1).map(row => row.id));
  const messages = env.session.deriveMessages().filter(msg => selectedIds.has(msg.id));
  assert.equal(region.chars, contentChars(messages));
  assert.equal(messages.at(-1).role, 'tool');
  assertToolPairs(messages);
  assert.ok(end < rows.length - 1);
  assert.equal(env.calls.length, 0);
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

test('providers default to wildcard with exact opt-in allowlists and no missing routes', () => {
  assert.deepEqual(DEFAULTS.providers, ['*']);
  assert.deepEqual(cfg.providers, ['*']);
  const allowlist = resolveSettings({ providers: ['xingchi', 'omniai'] });
  for (const provider of ['xingchi', 'omniai', 'arbitrary-provider']) assert.equal(matchesProvider(cfg, provider), true);
  for (const provider of ['xingchi', 'omniai']) assert.equal(matchesProvider(allowlist, provider), true);
  for (const provider of ['other', 'OMNIAI', 'omniai-extra', ' omniai']) assert.equal(matchesProvider(allowlist, provider), false);
  for (const provider of [undefined, null, '', '   ', 42]) {
    assert.equal(matchesProvider(cfg, provider), false);
    assert.equal(matchesProvider(allowlist, provider), false);
  }
});

const omniaiTurnLimit = () => new Error('omniai API error (400): {"code":"session_turn_limit_exceeded","message":"当前会话模型已回复 100 轮，达到上限。Codex 请输入 /compact 压缩上下文后继续，或输入 /new 新开会话；其他客户端请新建对话。This conversation has reached 100 model turns. Run /compact to continue with a summarized context, or /new to start a new session.","type":"invalid_request_error"}');

test('failure match requires exact upstream marker rather than generic errors', () => {
  assert.ok(isTurnLimitFailure({ message: 'API 400 {"code":"session_turn_limit_exceeded"}' }));
  assert.ok(isTurnLimitFailure(omniaiTurnLimit()));
  for (const failure of [undefined, null, {}, { code: 'RATE_LIMIT', status: 429 }, { status: 400, message: 'bad request' }, { code: 'QUOTA_EXCEEDED' }, { code: 'CONTEXT_WINDOW_EXCEEDED' }, { message: 'not_session_turn_limit_exceeded_x' }]) assert.equal(isTurnLimitFailure(failure), false);
});

test('turn-limit detection traverses bounded cause/error wrappers safely through cycles', () => {
  const cycle = new Error('wrapper');
  cycle.cause = cycle;
  cycle.error = { cause: cycle };
  assert.equal(isTurnLimitFailure(cycle), false);
  cycle.error.error = omniaiTurnLimit();
  assert.equal(isTurnLimitFailure(cycle), true);
  assert.equal(isTurnLimitFailure({ cause: { error: { code: 'session_turn_limit_exceeded' } } }), true);
  let deep = omniaiTurnLimit();
  for (let i = 0; i < 16; i++) deep = { cause: deep };
  assert.equal(isTurnLimitFailure(deep), false, 'node budget bounds traversal');
});

test('native long backlog compacts in bounded batches, flushes, preserves tools and replays identically', async () => {
  const env = setupNative(180, { userEvery: 9 });
  const beforeLog = env.session.seq;
  const lastId = env.session.deriveMessages().at(-1).id;
  const decision = { kind: 'enter', messages: [], startsRequestSeries: true };
  assert.equal(await env.controller.preStep(env.payload, async () => decision), decision);
  assert.ok(env.calls.length >= 2);
  for (const messages of env.calls) {
    assert.ok(messages.filter(m => m.role === 'assistant').length <= 20);
    assert.ok(messages.filter(m => m.role === 'user').length + 1 <= 5);
    assert.ok(contentChars(messages) <= 96_000);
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

test('wildcard guard compacts arbitrary routes and recovers omniai only after persistence', async () => {
  for (const provider of ['omniai', 'arbitrary-provider']) {
    const preventive = setupNative(80);
    const decision = { kind: 'enter', messages: [] };
    assert.equal(await preventive.controller.preStep({ ...preventive.payload, modelSelection: { provider } }, async () => decision), decision);
    assert.equal(preventive.calls.length, 1);

    const persisted = Promise.withResolvers();
    const release = Promise.withResolvers();
    const env = setupNative(45, { flushHook: async () => { persisted.resolve(); await release.promise; } });
    const payload = { ...env.payload, provider, failure: { cause: omniaiTurnLimit() } };
    let settled = false;
    let delegated = 0;
    const next = async () => { delegated++; };
    const pending = env.controller.requestError(payload, next);
    void pending.then(() => { settled = true; });
    await persisted.promise;
    assert.equal(settled, false, 'retry cannot escape before flush settles');
    assert.equal(env.calls.length, 1);
    release.resolve();
    assert.deepEqual(await pending, { kind: 'retry' });
    assert.equal(env.flushes(), 1);
    assert.equal(delegated, 0);
    assert.equal(await env.controller.requestError(payload, next), undefined);
    assert.equal(delegated, 1);
    assert.equal(env.calls.length, 1, 'same failed step exhausts its recovery allowance');
  }
});

test('guard excludes unlisted and missing providers without mutating history', async () => {
  for (const provider of ['omniai', 'xingchi-extra', undefined, '']) {
    const env = setupNative(90, { config: resolveSettings({ providers: ['xingchi'] }) });
    const revision = env.session.seq;
    const next = async () => ({ kind: 'enter', messages: [] });
    await env.controller.requestError({ ...env.payload, provider, failure: omniaiTurnLimit() }, next);
    assert.equal(env.calls.length, 0);
    assert.equal(env.session.seq, revision);
  }
  const env = setupNative(90);
  env.agent.model.current = () => undefined;
  env.agent.options = {};
  env.agent.session.requestHeader = () => undefined;
  const revision = env.session.seq;
  const decision = { kind: 'enter', messages: [] };
  assert.equal(await env.controller.preStep({ ...env.payload, modelSelection: undefined }, async () => decision), decision);
  let delegated = 0;
  await env.controller.requestError({ ...env.payload, failure: omniaiTurnLimit() }, async () => { delegated++; });
  assert.equal(delegated, 1);
  assert.equal(env.calls.length, 0);
  assert.equal(env.session.seq, revision);
});

test('failed persistence prevents turn-limit recovery and consumes its bounded allowance', async () => {
  const env = setupNative(45, { flushHook: () => { throw new Error('storage unavailable'); } });
  const payload = { ...env.payload, provider: 'omniai', failure: omniaiTurnLimit() };
  let delegated = 0;
  const next = async () => { delegated++; };
  assert.equal(await env.controller.requestError(payload, next), undefined);
  assert.equal(await env.controller.requestError(payload, next), undefined);
  assert.equal(delegated, 2);
  assert.equal(env.calls.length, 1);
  assert.equal(env.flushes(), 1);
});

test('different route and ordinary 400 do not mutate or request a summary', async () => {
  const env = setupNative(90, { config: resolveSettings({ providers: ['xingchi'] }) });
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
  const fiber = await ctx.plugin({ name: 'turn-guard-test', apply, inject: ['agents', 'sessionProjections'] }, { providers: ['xingchi'] });
  assert.equal(fiber.state, 2);
  assert.equal(commands.length, 1);
  const status = await commands[0].handler({ agent: env.agent });
  assert.match(status.text, /自动摘要保护已就绪/);
  assert.match(status.text, /v1\.0\.7/);
  assert.match(status.text, /单次摘要取消期限：180 秒/);
  assert.match(status.text, /本次摘要总预算：420 秒/);
  assert.match(status.text, /瞬态摘要重试上限：1/);
  env.agent.model.current = () => ({ provider: 'other', model: 'test' });
  assert.match((await commands[0].handler({ agent: env.agent })).text, /本会话未启用轮数保护/);
  env.agent.model.current = () => ({ provider: 'xingchi', model: 'test' });
  ctx.get('agentPresets').serviceFor = () => undefined;
  assert.match((await commands[0].handler({ agent: env.agent })).text, /当前无法执行自动摘要/);
  await fiber.dispose();
});

test('default wildcard status reports omniai ready and the full selected-route scope', async () => {
  const ctx = new Context();
  const env = setupNative(10);
  env.agent.ctx = new Context();
  env.agent.model.current = () => ({ provider: 'omniai', model: 'test' });
  const commands = [];
  ctx.provide('agents', { list: () => [env.agent] });
  ctx.provide('agentPresets', { serviceFor: () => env.native });
  ctx.provide('sessionProjections', { register: async () => ({ stateOf: session => ({ rows: rowsForEvents(session.snapshotEvents()) }) }) });
  ctx.provide('commands', { register: definition => { commands.push(definition); return () => {}; } });
  const fiber = await ctx.plugin({ name: 'turn-guard-wildcard-test', apply, inject: ['agents', 'sessionProjections'] }, {});
  try {
    assert.equal(fiber.state, 2);
    const status = await commands[0].handler({ agent: env.agent });
    assert.match(status.text, /自动摘要保护已就绪/);
    assert.match(status.text, /当前路由：omniai/);
    assert.match(status.text, /适用路由：所有已选择路由（\*）/);
    const originalGet = env.agent.ctx.get;
    try {
      env.agent.ctx.get = () => { throw new Error('simulated backend initialization failure'); };
      const failed = await commands[0].handler({ agent: env.agent });
      assert.equal(failed.kind, 'success');
      assert.match(failed.text, /摘要后端初始化失败/);
      assert.match(failed.text, /原生摘要后端：不可用/);
      assert.doesNotMatch(failed.text, /自动摘要保护已就绪/);
    } finally {
      env.agent.ctx.get = originalGet;
    }
  } finally {
    await fiber.dispose();
  }
});

test('checkpoint treats finish as terminal and never waits for extra stream chunks', async () => {
  const { BlockAssembler, LlmError } = await hostImport('@deepseek-ai/dsh-llm');
  const chunks = [
    { type: 'block-start', index: 0, blockType: 'text' },
    { type: 'text-delta', index: 0, text: 'Short checkpoint.' },
    { type: 'block-end', index: 0, block: { type: 'text', text: 'Short checkpoint.' } },
    { type: 'usage', usage: { inputTokens: 2, outputTokens: 4, totalTokens: 6 } },
    { type: 'finish', reason: { kind: 'stop' } },
  ];
  let index = 0;
  let requestedPastFinish = false;
  let returned = false;
  const stream = {
    [Symbol.asyncIterator]() {
      return {
        async next() {
          if (index < chunks.length) return { value: chunks[index++], done: false };
          requestedPastFinish = true;
          return new Promise(() => {});
        },
        async return() { returned = true; return { done: true }; },
      };
    },
  };
  const llm = { prepareCall: async request => ({ config: request, stream: () => stream }) };
  const agent = { session: { id: 'test-session', requestHeader: () => ({ config: { provider: 'xingchi', model: 'test' } }) } };
  let timer;
  try {
    const result = await Promise.race([
      summarizeCheckpoint({ llm, BlockAssembler, LlmError, nativeConfig: {}, settings: cfg }, { messages: [{ role: 'user', content: [{ type: 'text', text: 'old history' }] }] }, agent, new AbortController().signal),
      new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('checkpoint waited after finish')), 1000); }),
    ]);
    assert.equal(result.summary[0].text, 'Short checkpoint.');
    assert.equal(requestedPastFinish, false);
    assert.equal(returned, true);
  } finally {
    clearTimeout(timer);
  }
});

test('manifest, localized resources, host schema and icon are complete without install scripts', () => {
  const root = fileURLToPath(new URL('../', import.meta.url));
  const manifest = JSON.parse(readFileSync(join(root, 'package.json'), 'utf8'));
  assert.equal(manifest.engines.dsh, '0.2.2-rc.5');
  assert.equal(manifest.version, '1.0.7');
  assert.equal(manifest.scripts, undefined);
  for (const file of ['index.js', 'guard.js', 'policy.js', 'checkpoint.js', 'cordis.patch.yml', 'README.md', 'locale/en.json', 'locale/zh.json', 'icon.svg']) assert.ok(existsSync(join(root, file)));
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

function transientTimeout() {
  return Object.assign(new Error('pi-ai stream idle timeout after 300000ms'), { code: 'UNKNOWN' });
}
function summaryResult() {
  const summary = [{ type: 'text', text: 'Task, constraints, completed work and next action preserved.' }];
  return { summary, provider: 'xingchi', model: 'test', rawOutput: summary, llmStreamCall: true };
}
function waitForAbort(signal, onAbort = () => {}) {
  return new Promise((resolve, reject) => {
    const stop = () => { onAbort(); reject(signal.reason); };
    if (signal.aborted) stop();
    else signal.addEventListener('abort', stop, { once: true });
  });
}
function assertClosedCompactions(session, expected) {
  const events = session.snapshotEvents();
  const starts = events.filter(event => event.type === 'compaction/start');
  const ends = events.filter(event => event.type === 'compaction/end');
  assert.equal(starts.length, expected);
  assert.equal(ends.length, expected);
  for (const start of starts) assert.equal(ends.filter(end => end.data.compactionId === start.data.compactionId).length, 1);
}

test('summary deadline and character settings are bounded and zero disables transient retries', () => {
  assert.equal(cfg.summaryTimeoutMs, 180_000);
  assert.equal(cfg.summaryBudgetMs, 420_000);
  assert.equal(cfg.maxSummaryRetries, 1);
  assert.equal(resolveSettings({ maxSummaryRetries: 0 }).maxSummaryRetries, 0);
  assert.equal(resolveSettings({ summaryTimeoutMs: 10, summaryBudgetMs: 10, maxSummaryRetries: 2 }).summaryBudgetMs, 10);
  assert.equal(resolveSettings({ summaryTimeoutMs: 300_000, summaryBudgetMs: 600_000 }).summaryTimeoutMs, 300_000);
  assert.equal(resolveSettings({ batchChars: 1 }).batchChars, 1);
  assert.equal(resolveSettings({ batchChars: 1_000_000 }).batchChars, 1_000_000);
  for (const input of [
    { maxSummaryRetries: -1 }, { maxSummaryRetries: 3 }, { maxSummaryRetries: 0.5 },
    { summaryTimeoutMs: 9 }, { summaryTimeoutMs: 300_001 },
    { summaryBudgetMs: 9 }, { summaryBudgetMs: 600_001 }, { summaryBudgetMs: Infinity },
    { batchChars: 0 }, { batchChars: -1 }, { batchChars: 1.5 }, { batchChars: 1_000_001 }, { batchChars: Infinity },
  ]) assert.throws(() => resolveSettings(input));
});

test('transient summary classification preserves hard terminal codes ahead of timeout causes', () => {
  assert.equal(isTransientSummaryFailure(transientTimeout()), true);
  assert.equal(isTransientSummaryFailure(Object.assign(new Error('connect failed'), { code: 'ETIMEDOUT' })), true);
  for (const code of ['AUTH', 'QUOTA', 'ACCOUNT_QUOTA', 'RATE_LIMIT', 'ABORTED', 'INVALID_CONFIG', 'MAX_TOKENS']) {
    const error = Object.assign(new Error('terminal summary failure', { cause: transientTimeout() }), { code });
    assert.equal(isTransientSummaryFailure(error), false, code);
  }
  for (const status of [400, 401, 403, 408, 429]) assert.equal(isTransientSummaryFailure(Object.assign(new Error('timeout'), { status })), false, String(status));
  assert.equal(isTransientSummaryFailure(Object.assign(new Error('unspecified failure'), { code: 'UNKNOWN' })), false);
  const cycle = new Error('ordinary failure'); cycle.cause = cycle;
  assert.equal(isTransientSummaryFailure(cycle), false);
});

test('known pi-ai idle timeout retries once using a strictly smaller balanced native range', async () => {
  const env = setupNative(80, { summarizeHook: ({ attempt }) => { if (attempt === 1) throw transientTimeout(); } });
  const decision = { kind: 'enter', messages: [], startsRequestSeries: true };
  let delegated = 0;
  assert.equal(await env.controller.preStep(env.payload, async () => { delegated++; return decision; }), decision);
  assert.equal(delegated, 1);
  assert.equal(env.calls.length, 2);
  const first = env.calls[0].filter(message => message.role === 'assistant').length;
  const second = env.calls[1].filter(message => message.role === 'assistant').length;
  assert.ok(second > 0 && second < first);
  for (const messages of env.calls) {
    const calls = messages.filter(message => message.role === 'assistant').flatMap(message => message.content.filter(block => block.type === 'tool-call').map(block => block.id));
    const results = messages.filter(message => message.role === 'tool').map(message => message.toolCallId);
    assert.deepEqual(calls.sort(), results.sort());
  }
  assert.equal(env.flushes(), 1);
  assertClosedCompactions(env.session, 2);
});

test('a transient failure halves the character target when turn limits alone would select the same input', async () => {
  const config = resolveSettings({ batchModel: 40, batchUser: 8, batchChars: 15_000 });
  const env = setupNative(80, {
    config,
    toolText: '工具内容'.repeat(500),
    summarizeHook: ({ attempt }) => { if (attempt === 1) throw transientTimeout(); },
  });
  const decision = { kind: 'enter', messages: [] };
  assert.equal(await env.controller.preStep(env.payload, async () => decision), decision);
  assert.equal(env.calls.length, 2);
  const first = env.calls[0];
  const second = env.calls[1];
  assert.ok(first.filter(msg => msg.role === 'assistant').length < config.batchModel / 2);
  assert.ok(first.filter(msg => msg.role === 'user').length < config.batchUser / 2);
  assert.ok(contentChars(first) <= config.batchChars);
  assert.ok(contentChars(second) <= config.batchChars / 2);
  assert.ok(contentChars(second) < contentChars(first));
  for (const messages of env.calls) assertToolPairs(messages);
  assert.equal(env.flushes(), 1);
  assertClosedCompactions(env.session, 2);
});

test('an oversized first complete tool unit retries once without splitting or deleting history', async () => {
  const config = resolveSettings({ batchChars: 1000 });
  const env = setupNative(80, {
    config,
    toolText: '大'.repeat(12_000),
    summarizeHook: () => { throw transientTimeout(); },
  });
  const before = env.session.deriveMessages();
  const region = selectRegion(env.readRows(), config);
  assert.ok(region && region.chars > config.batchChars);
  assert.equal(region.model, 1);
  let delegated = 0;
  await assert.rejects(env.controller.preStep(env.payload, async () => { delegated++; return { kind: 'enter', messages: [] }; }), error => error.code === 'SUMMARY_FAILED');
  assert.equal(env.calls.length, 2);
  assert.deepEqual(env.calls[1], env.calls[0]);
  assert.ok(contentChars(env.calls[0]) > config.batchChars);
  for (const messages of env.calls) assertToolPairs(messages);
  assert.equal(delegated, 0);
  assert.equal(env.flushes(), 0);
  assert.deepEqual(env.session.deriveMessages(), before);
  assert.equal(env.session.surface.replaceGeneration, 0);
  assert.equal(env.session.snapshotEvents().filter(event => event.type === 'compaction/summary').length, 0);
  assertClosedCompactions(env.session, 2);
});

test('a minimum complete region may retry unchanged after a closed transient failure and then commit', async () => {
  const config = resolveSettings({ batchChars: 1 });
  let before;
  const env = setupNative(80, {
    config,
    summarizeHook: ({ attempt, session }) => {
      if (attempt === 1) throw transientTimeout();
      assert.deepEqual(session.deriveMessages(), before);
      assert.equal(session.surface.replaceGeneration, 0);
      const ends = session.snapshotEvents().filter(event => event.type === 'compaction/end');
      assert.equal(ends.length, 1);
      assert.ok(ends[0].data.error);
    },
  });
  before = env.session.deriveMessages();
  const decision = { kind: 'enter', messages: [] };
  let delegated = 0;
  assert.equal(await env.controller.preStep(env.payload, async () => { delegated++; return decision; }), decision);
  assert.equal(env.calls.length, 2);
  assert.deepEqual(env.calls[1], env.calls[0]);
  for (const messages of env.calls) assertToolPairs(messages);
  assert.equal(delegated, 1);
  assert.equal(env.flushes(), 1);
  assert.equal(env.session.snapshotEvents().filter(event => event.type === 'compaction/summary').length, 1);
  assert.ok(countTurns(env.readRows()).model < 80);
  assertClosedCompactions(env.session, 2);
});

test('parent cancellation during same-region retry backoff cannot open another transaction', async () => {
  const abort = new AbortController();
  const reason = new Error('stop during same-region backoff');
  let abortTimer;
  const env = setupNative(80, {
    config: resolveSettings({ batchChars: 1 }),
    summarizeHook: () => {
      abortTimer = setTimeout(() => abort.abort(reason), 10);
      throw transientTimeout();
    },
  });
  const before = env.session.deriveMessages();
  let delegated = 0;
  try {
    await assert.rejects(env.controller.preStep({ ...env.payload, signal: abort.signal }, async () => { delegated++; return { kind: 'enter', messages: [] }; }), error => error === reason);
  } finally {
    clearTimeout(abortTimer);
  }
  assert.equal(env.calls.length, 1);
  assert.equal(delegated, 0);
  assert.equal(env.flushes(), 0);
  assert.deepEqual(env.session.deriveMessages(), before);
  assertClosedCompactions(env.session, 1);
});

test('persistent transient summaries exhaust the shared retry allowance without advancing the task', async () => {
  const env = setupNative(90, { summarizeHook: () => { throw transientTimeout(); } });
  const before = env.session.deriveMessages();
  let delegated = 0;
  await assert.rejects(env.controller.preStep(env.payload, async () => { delegated++; return { kind: 'enter', messages: [] }; }), error => error.code === 'SUMMARY_FAILED');
  assert.equal(env.calls.length, 2);
  assert.equal(delegated, 0);
  assert.equal(env.flushes(), 0);
  assert.deepEqual(env.session.deriveMessages(), before);
  assert.equal(env.session.snapshotEvents().filter(event => event.type === 'compaction/summary').length, 0);
  assertClosedCompactions(env.session, 2);
});

test('zero transient retry setting performs only the original native attempt', async () => {
  const env = setupNative(90, { config: resolveSettings({ maxSummaryRetries: 0 }), summarizeHook: () => { throw transientTimeout(); } });
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })));
  assert.equal(env.calls.length, 1);
  assertClosedCompactions(env.session, 1);
});

test('cooperative summary deadline aborts native work and closes its failed bracket', async () => {
  let observed = 0;
  const env = setupNative(90, { config: resolveSettings({ summaryTimeoutMs: 20, summaryBudgetMs: 500, maxSummaryRetries: 0 }), summarizeHook: ({ signal }) => waitForAbort(signal, () => { observed++; }) });
  const before = env.session.deriveMessages();
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })));
  assert.equal(observed, 1);
  assert.equal(env.calls.length, 1);
  assert.deepEqual(env.session.deriveMessages(), before);
  assertClosedCompactions(env.session, 1);
});

test('parent cancellation is preserved and never becomes a transient summary retry', async () => {
  const abort = new AbortController();
  const reason = new Error('parent requested stop');
  const started = Promise.withResolvers();
  const env = setupNative(90, { summarizeHook: ({ signal }) => { started.resolve(); return waitForAbort(signal); } });
  const before = env.session.deriveMessages();
  let delegated = 0;
  const pending = env.controller.preStep({ ...env.payload, signal: abort.signal }, async () => { delegated++; return { kind: 'enter', messages: [] }; });
  await started.promise;
  abort.abort(reason);
  await assert.rejects(pending, error => error === reason);
  assert.equal(env.calls.length, 1);
  assert.equal(delegated, 0);
  assert.deepEqual(env.session.deriveMessages(), before);
  assertClosedCompactions(env.session, 1);
});

test('hard terminal summary failures with timeout causes do not retry native work', async () => {
  for (const code of ['AUTH', 'QUOTA', 'RATE_LIMIT', 'ABORTED']) {
    const env = setupNative(90, { summarizeHook: () => { throw Object.assign(new Error('terminal provider failure', { cause: transientTimeout() }), { code }); } });
    const before = env.session.deriveMessages();
    await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })));
    assert.equal(env.calls.length, 1, code);
    assert.deepEqual(env.session.deriveMessages(), before);
    assertClosedCompactions(env.session, 1);
  }
});

test('summary retries stay globally bounded across successful backlog batches', async () => {
  const env = setupNative(180, { summarizeHook: ({ attempt }) => { if (attempt !== 2) throw transientTimeout(); } });
  let delegated = 0;
  await assert.rejects(env.controller.preStep(env.payload, async () => { delegated++; return { kind: 'enter', messages: [] }; }));
  assert.equal(env.calls.length, 3);
  assert.equal(env.flushes(), 1);
  assert.equal(delegated, 0);
  assert.equal(env.session.snapshotEvents().filter(event => event.type === 'compaction/summary').length, 1);
  assertClosedCompactions(env.session, 3);
});

test('the overall cooperative budget prevents another native attempt after expiry', async () => {
  const env = setupNative(90, { config: resolveSettings({ batchChars: 1, summaryTimeoutMs: 100, summaryBudgetMs: 20, maxSummaryRetries: 2 }), summarizeHook: ({ signal }) => waitForAbort(signal) });
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })));
  assert.equal(env.calls.length, 1);
  assertClosedCompactions(env.session, 1);
});

test('persistence timeout fails closed without repeating a committed native summary', async () => {
  const env = setupNative(90, { flushHook: () => { throw transientTimeout(); } });
  let delegated = 0;
  await assert.rejects(env.controller.preStep(env.payload, async () => { delegated++; return { kind: 'enter', messages: [] }; }), error => error.code === 'PERSIST_FAILED');
  assert.equal(env.calls.length, 1);
  assert.equal(env.flushes(), 1);
  assert.equal(delegated, 0);
  assert.ok(countTurns(env.readRows()).model < 80);
  assertClosedCompactions(env.session, 1);
});

test('a partially written summary event forbids transient retry even with unchanged surface', async () => {
  const env = setupNative(90);
  const before = env.session.deriveMessages();
  const append = env.session.append.bind(env.session);
  env.session.append = (type, data, ...options) => {
    if (type === 'user/message' && options[0]?.surfaceOp?.op === 'replace') throw transientTimeout();
    return append(type, data, ...options);
  };
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })), error => error.code === 'UNCONFIRMED_SUMMARY');
  assert.equal(env.calls.length, 1);
  assert.deepEqual(env.session.deriveMessages(), before);
  assert.equal(env.session.snapshotEvents().filter(event => event.type === 'compaction/summary').length, 1);
  assertClosedCompactions(env.session, 1);
});

test('an end marker with the wrong compaction identity forbids another summary attempt', async () => {
  const env = setupNative(90, { summarizeHook: () => { throw transientTimeout(); } });
  const append = env.session.append.bind(env.session);
  env.session.append = (type, data, ...options) => append(type, type === 'compaction/end' ? { ...data, compactionId: randomUUID() } : data, ...options);
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })), error => error.code === 'UNCONFIRMED_SUMMARY');
  assert.equal(env.calls.length, 1);
  const events = env.session.snapshotEvents();
  assert.equal(events.filter(event => event.type === 'compaction/start').length, 1);
  assert.equal(events.filter(event => event.type === 'compaction/end').length, 1);
  assert.notEqual(events.find(event => event.type === 'compaction/start').data.compactionId, events.find(event => event.type === 'compaction/end').data.compactionId);
});

test('a replacement followed by a failed close cannot release a second native transaction', async () => {
  const env = setupNative(90);
  const append = env.session.append.bind(env.session);
  env.session.append = (type, data, ...options) => { if (type === 'compaction/end') throw transientTimeout(); return append(type, data, ...options); };
  await assert.rejects(env.controller.preStep(env.payload, async () => ({ kind: 'enter', messages: [] })), error => error.code === 'UNCONFIRMED_SUMMARY');
  assert.equal(env.calls.length, 1);
  assert.ok(env.session.surface.replaceGeneration > 0);
  assert.equal(env.session.snapshotEvents().filter(event => event.type === 'compaction/end').length, 0);
});

test('late successful native settlement remains serialized after the cooperative deadline', async () => {
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  let childSignal;
  let pendingSettled = false;
  const env = setupNative(90, { config: resolveSettings({ summaryTimeoutMs: 20, summaryBudgetMs: 500 }), summarizeHook: async ({ signal }) => { childSignal = signal; started.resolve(); await release.promise; return summaryResult(); } });
  const decision = { kind: 'enter', messages: [] };
  const pending = env.controller.preStep(env.payload, async () => decision);
  void pending.then(() => { pendingSettled = true; }, () => { pendingSettled = true; });
  await started.promise;
  await new Promise(resolve => setTimeout(resolve, 35));
  try {
    assert.equal(childSignal.aborted, true);
    assert.equal(pendingSettled, false);
    await assert.rejects(env.controller.preStep(env.payload, async () => decision), error => error.code === 'BUSY');
    assert.equal(env.calls.length, 1);
  } finally {
    release.resolve();
  }
  assert.equal(await pending, decision);
  assert.equal(env.calls.length, 1);
  assert.equal(env.flushes(), 1);
  assertClosedCompactions(env.session, 1);
});

test('owned deadline cancellation can retry SDK abort errors after native settlement', async () => {
  const env = setupNative(80, {
    config: resolveSettings({ summaryTimeoutMs: 20, summaryBudgetMs: 1000 }),
    summarizeHook: ({ signal, attempt }) => {
      if (attempt !== 1) return;
      return new Promise((resolve, reject) => signal.addEventListener('abort', () => reject(Object.assign(new Error('SDK cancelled the summary', { cause: signal.reason }), { code: 'ABORTED' })), { once: true }));
    },
  });
  const decision = { kind: 'enter', messages: [] };
  assert.equal(await env.controller.preStep(env.payload, async () => decision), decision);
  assert.equal(env.calls.length, 2);
  assert.equal(env.flushes(), 1);
  assert.ok(env.calls[1].length < env.calls[0].length);
  assertClosedCompactions(env.session, 2);
});

test('a deadline does not mask a late authentication rejection as a retryable timeout', async () => {
  const env = setupNative(90, {
    config: resolveSettings({ summaryTimeoutMs: 20, summaryBudgetMs: 1000 }),
    summarizeHook: ({ signal }) => new Promise((resolve, reject) => signal.addEventListener('abort', () => reject(Object.assign(new Error('invalid API key', { cause: signal.reason }), { code: 'AUTH', status: 401 })), { once: true })),
  });
  const before = env.session.deriveMessages();
  await assert.rejects(env.controller.preStep(env.payload, async () => { assert.fail('must not continue after AUTH'); }));
  assert.equal(env.calls.length, 1);
  assert.equal(env.flushes(), 0);
  assert.deepEqual(env.session.deriveMessages(), before);
  assertClosedCompactions(env.session, 1);
});

test('a late native commit is flushed before parent cancellation is propagated', async () => {
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const abort = new AbortController();
  const reason = new Error('parent stopped while SDK was pending');
  const env = setupNative(90, { summarizeHook: async () => { started.resolve(); await release.promise; return summaryResult(); } });
  let delegated = 0;
  const pending = env.controller.preStep({ ...env.payload, signal: abort.signal }, async () => { delegated++; return { kind: 'enter', messages: [] }; });
  const rejected = assert.rejects(pending, error => error === reason);
  await started.promise;
  abort.abort(reason);
  release.resolve();
  await rejected;
  assert.equal(env.calls.length, 1);
  assert.equal(env.flushes(), 1);
  assert.equal(delegated, 0);
  assert.ok(countTurns(env.readRows()).model < 80);
  assertClosedCompactions(env.session, 1);
});
