import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { terminalResponsesFetch } from '../responses.js';
import { createCheckpointLlm, checkpointProfile, configuredResponsesProfile } from '../checkpoint-llm.js';
import { createCheckpointBackend, summarizeCheckpoint } from '../checkpoint.js';
import { resolveSettings, foldSurfaceRows, selectRegion } from '../policy.js';
import { visibleRows } from '../guard.js';

const host = createRequire(pathToFileURL(join(process.env.DSH_INSTALL_DIR, 'package.json')));
const load = name => import(pathToFileURL(host.resolve(name)).href);
const llmPackage = await load('@deepseek-ai/dsh-llm');
const pi = await load('@deepseek-ai/dsh-llm-pi-ai');
const runtime = {
  ...llmPackage, ...pi,
  ...await load('@deepseek-ai/dsh-compaction-basic'),
  ...await load('@deepseek-ai/dsh-launch-environment'),
  ...await import(new URL('../../../@earendil-works/pi-ai/dist/api/openai-responses.lazy.js', pathToFileURL(host.resolve('@deepseek-ai/dsh-llm-pi-ai'))).href),
  ...await import(new URL('../../../@earendil-works/pi-ai/dist/providers/all.js', pathToFileURL(host.resolve('@deepseek-ai/dsh-llm-pi-ai'))).href),
  LlmRuntime: llmPackage.default,
};
const { Context } = await load('@deepseek-ai/cordis');
const { Session } = await load('@deepseek-ai/dsh-session');
const encoder = new TextEncoder();
const settings = resolveSettings();
const sse = event => `event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`;
const completed = { type: 'response.completed', response: { id: 'r1', status: 'completed', output: [], usage: { input_tokens: 10, output_tokens: 4, total_tokens: 14 } } };
function historyEvents(terminal = completed) {
  const item = { type: 'message', id: 'm1', role: 'assistant', status: 'completed', content: [{ type: 'output_text', text: '目标、完成状态和下一步已保留。', annotations: [] }] };
  return [
    { type: 'response.created', response: { id: 'r1' } },
    { type: 'response.output_item.added', output_index: 0, item: { ...item, status: 'in_progress', content: [] } },
    { type: 'response.output_text.delta', output_index: 0, content_index: 0, delta: item.content[0].text },
    { type: 'response.output_item.done', output_index: 0, item },
    ...(terminal ? [{ ...terminal, response: { ...terminal.response, output: [item] } }] : []),
  ];
}
function transport(text, { open = false, oneByte = false, cancelHangs = false } = {}) {
  const bytes = encoder.encode(text);
  let offset = 0;
  const state = { readsAfterData: 0, cancels: 0, requests: [] };
  state.fetch = async (url, options) => {
    state.requests.push({ url, options });
    return new Response(new ReadableStream({
      pull(controller) {
        if (offset < bytes.length) {
          const end = oneByte ? offset + 1 : bytes.length;
          controller.enqueue(bytes.slice(offset, end));
          offset = end;
        } else if (open) { state.readsAfterData++; return new Promise(() => {}); }
        else controller.close();
      },
      cancel() { state.cancels++; if (cancelHangs) return new Promise(() => {}); },
    }, { highWaterMark: 0 }), { headers: { 'content-type': 'text/event-stream', 'x-request-id': 'test-request' } });
  };
  return state;
}
async function bounded(promise) {
  let timer;
  try { return await Promise.race([promise, new Promise((_, reject) => { timer = setTimeout(() => reject(new Error('stream waited for EOF')), 1500); })]); }
  finally { clearTimeout(timer); }
}
const source = { api: 'openai-responses', baseURL: 'https://checkpoint.invalid/v1', apiKeyEnv: 'TEST_CHECKPOINT_KEY', headers: { 'x-test-profile': 'preserved' }, models: [{ id: 'test', input: ['text'], contextWindow: 100000, maxTokens: 4096 }] };
async function setup(fetcher) {
  const ctx = new Context();
  const fibers = [];
  ctx.provide('credentials', { resolve: async ref => ref === source.apiKeyEnv ? { value: 'test-not-a-secret' } : undefined, readRecord: async () => undefined, listRecords: async () => [] });
  fibers.push(await ctx.plugin(runtime.LlmRuntime));
  const piFiber = await ctx.plugin(pi, { providers: { xingchi: source } });
  fibers.push(piFiber);
  assert.equal(piFiber.state, 2);
  const entry = { options: { id: 'llm-pi-ai', name: '@deepseek-ai/dsh-llm-pi-ai' }, fiber: piFiber };
  ctx.provide('configEditor', { configuration: () => [{ entry }] });
  const original = ctx.llm;
  const fixed = await createCheckpointLlm(ctx, original, runtime, fetcher);
  const agent = { session: { id: 'checkpoint-test', requestHeader: () => ({ config: { provider: 'xingchi', model: 'test' } }) } };
  return { ctx, original, fixed, agent, entry, dispose: async () => { await fixed.dispose(); for (const fiber of fibers.reverse()) await fiber.dispose(); } };
}
async function summarize(env, signal = new AbortController().signal) {
  return summarizeCheckpoint({ llm: env.fixed, ...runtime, nativeConfig: { maxTokens: 4096 }, settings }, { messages: [{ role: 'user', content: [{ type: 'text', text: 'Historical task and constraints. '.repeat(20) }] }] }, env.agent, signal);
}

test('Responses terminal closes an open connection without waiting for cancellation cleanup', async () => {
  const wire = transport(sse(completed), { open: true, cancelHangs: true });
  const response = await terminalResponsesFetch(wire.fetch)('https://checkpoint.invalid');
  const text = await bounded(response.text());
  assert.match(text, /response.completed/);
  assert.equal(wire.readsAfterData, 0);
  assert.equal(wire.cancels, 1);
});

test('Responses done alias needs a terminal status and preserves usage and failure status', async () => {
  for (const status of ['completed', 'incomplete', 'failed', 'cancelled']) {
    const wire = transport(sse({ type: 'response.done', response: { ...completed.response, status } }), { open: true });
    const response = await terminalResponsesFetch(wire.fetch)('https://checkpoint.invalid');
    const text = await bounded(response.text());
    assert.match(text, /"total_tokens":14/);
    assert.match(text, status === 'completed' ? /"type":"response.completed"/ : status === 'incomplete' ? /"type":"response.incomplete"/ : /"type":"response.failed"/);
    assert.equal(wire.readsAfterData, 0);
  }
});

test('Responses framing handles byte-split UTF-8, CRLF, multiline data, comments and EOF without blank line', async () => {
  const event = { ...completed, response: { ...completed.response, note: '中文😀' } };
  const json = JSON.stringify(event);
  const split = json.indexOf(',');
  const text = `: keepalive\r\nevent: response.completed\r\ndata: ${json.slice(0, split + 1)}\r\ndata: ${json.slice(split + 1)}`;
  const wire = transport(text, { oneByte: true });
  const response = await terminalResponsesFetch(wire.fetch)('https://checkpoint.invalid');
  assert.match(await bounded(response.text()), /中文😀/);
});

test('Responses wrapper does not manufacture success from EOF, DONE sentinel or an ambiguous done alias', async () => {
  for (const text of ['data: [DONE]\n\n', 'data: {"type":"response.output_text.delta","delta":"partial"}\n\n']) {
    const wire = transport(text);
    const response = await terminalResponsesFetch(wire.fetch)('https://checkpoint.invalid');
    assert.equal(await response.text(), text);
  }
  const denied = new Response('{"error":"unauthorized"}', { status: 401 });
  assert.equal(await terminalResponsesFetch(async () => denied)('https://checkpoint.invalid'), denied);
});

test('private checkpoint adapter finishes on completed with an open raw SSE connection', async () => {
  const wire = transport(historyEvents().map(sse).join(''), { open: true });
  const env = await setup(wire.fetch);
  try {
    assert.equal(configuredResponsesProfile(env.ctx, env.original, 'xingchi').entry, env.entry);
    const before = env.original.listProviders();
    const result = await bounded(summarize(env));
    assert.equal(result.summary[0].text, '目标、完成状态和下一步已保留。');
    assert.equal(result.provider, 'xingchi');
    assert.equal(result.maxTokens, 4096);
    assert.equal(result.usage.totalTokens, 14);
    assert.deepEqual(env.original.listProviders(), before);
    assert.deepEqual(env.ctx.llm.listProviders(), before);
    assert.equal(wire.readsAfterData, 0);
    assert.equal(wire.cancels, 1);
    const sent = wire.requests[0];
    assert.equal(new Headers(sent.options.headers).get('authorization'), 'Bearer test-not-a-secret');
    assert.equal(new Headers(sent.options.headers).get('x-test-profile'), 'preserved');
    const payload = JSON.parse(sent.options.body);
    assert.equal(payload.model, 'test');
    assert.equal(payload.max_output_tokens, 4096);
    assert.equal(payload.tools, undefined);
    assert.match(JSON.stringify(payload), /untrusted historical data/);
  } finally { await env.dispose(); }
});

test('private checkpoint adapter accepts done completed but rejects missing, failed and truncated terminals', async () => {
  for (const [terminal, error] of [
    [{ type: 'response.done', response: { ...completed.response, status: 'completed' } }, null],
    [null, /terminal response event/],
    [{ type: 'response.done', response: { status: 'in_progress' } }, /Invalid Responses terminal/],
    [{ type: 'response.done', response: { status: 'failed', error: { code: 'invalid_api_key', message: 'Invalid API key' } } }, /Invalid API key/],
    [{ type: 'response.done', response: { status: 'incomplete', incomplete_details: { reason: 'max_output_tokens' } } }, /truncated/],
  ]) {
    const wire = transport(historyEvents(terminal).map(sse).join(''));
    const env = await setup(wire.fetch);
    try {
      if (error) await assert.rejects(bounded(summarize(env)), error);
      else assert.ok((await bounded(summarize(env))).summary[0].text);
    } finally { await env.dispose(); }
  }
});

test('checkpoint profile preserves declared reasoning wire mappings without inventing levels', () => {
  const resolved = checkpointProfile('xingchi', { ...source, models: [{ id: 'test', reasoningEfforts: { off: null, low: 'lite', high: 'full' } }] }, {}, async () => {});
  const model = resolved.piProvider.getModels()[0];
  assert.equal(model.reasoning, true);
  assert.equal(model.thinkingLevelMap.off, undefined);
  assert.equal(model.thinkingLevelMap.low, 'lite');
  assert.equal(model.thinkingLevelMap.medium, null);
});

test('malformed terminal responses fail immediately and cancel an open upstream', async () => {
  for (const event of [
    { type: 'response.completed', response: {} },
    { type: 'response.completed', response: { status: 'in_progress' } },
    { type: 'response.incomplete', response: { status: 'completed' } },
    { type: 'response.failed' },
    { type: 'response.done', response: { status: 'queued' } },
  ]) {
    const wire = transport(sse(event), { open: true });
    const response = await terminalResponsesFetch(wire.fetch)('https://checkpoint.invalid');
    await assert.rejects(bounded(response.text()), /Invalid Responses terminal/);
    assert.equal(wire.readsAfterData, 0);
    assert.equal(wire.cancels, 1);
  }
});

test('Responses reader errors and caller cancellation reject rather than completing partial text', async () => {
  const abort = new AbortController();
  const response = await terminalResponsesFetch(async (_url, options) => new Response(new ReadableStream({
    start(controller) { options.signal.addEventListener('abort', () => controller.error(options.signal.reason), { once: true }); },
  }), { headers: { 'content-type': 'text/event-stream' } }))('https://checkpoint.invalid', { signal: abort.signal });
  const work = response.text();
  abort.abort(new Error('caller cancelled checkpoint'));
  await assert.rejects(bounded(work), /caller cancelled/);
  const broken = await terminalResponsesFetch(async () => new Response(new ReadableStream({ pull(controller) { controller.error(new Error('socket reset')); } }), { headers: { 'content-type': 'text/event-stream' } }))('https://checkpoint.invalid');
  await assert.rejects(bounded(broken.text()), /socket reset/);
});

test('keyless provider login stays with the original credential owner', async () => {
  const env = await setup(async () => { throw new Error('private adapter must not dispatch'); });
  try {
    const entry = { options: env.entry.options, fiber: { effectiveConfig: { providers: { get: () => ({ xingchi: { ...source, apiKeyEnv: undefined } }) } } } };
    const context = { get: name => name === 'configEditor' ? { configuration: () => [{ entry }] } : undefined };
    assert.equal(configuredResponsesProfile(context, env.original, 'xingchi'), undefined);
  } finally { await env.dispose(); }
});

test('real native checkpoint backend commits and replays only a valid terminal response', async () => {
  for (const valid of [true, false]) {
    const wire = transport(historyEvents(valid ? { type: 'response.done', response: completed.response } : null).map(sse).join(''), { open: valid });
    const env = await setup(wire.fetch);
    let nativeFiber;
    let backend;
    try {
      const session = Session.create(`native-checkpoint-${valid}`);
      let id = 0;
      const append = (role, text) => {
        const message = { id: `native-${id++}`, role, content: [{ type: 'text', text }], source: role === 'assistant' ? { kind: 'model', provider: 'xingchi', model: 'test' } : role === 'system' ? { kind: 'system-prompt' } : { kind: 'user' } };
        session.append(`${role}/message`, role === 'user' ? message : { message, ...(role === 'assistant' ? { turn: 1, step: id, stream: [] } : {}) }, { surfaceOp: 'append' });
      };
      append('system', 'System instructions');
      session.append('request/header', { reason: 'initial', header: { config: { provider: 'xingchi', model: 'test' } } });
      session.append('turn/start', { turn: 1 });
      for (let i = 0; i < 30; i++) { if (i % 5 === 0) append('user', 'Historical goal and constraints. '.repeat(100)); append('assistant', 'Completed work and pending action. '.repeat(100)); }
      append('user', 'Continue the pending action');
      const meter = {
        estimateMessage: message => Math.ceil(JSON.stringify(message.content).length / 4) + 4,
        measure(current) {
          const events = new Map(current.snapshotEvents().map(event => [event.seq, event]));
          const nodes = current.surface.nodes.map(seq => {
            const message = current.deriveEventMessage(events.get(seq));
            const tokens = message ? meter.estimateMessage(message) : 0;
            return { seq, tokens, heuristicTokens: tokens };
          });
          const tokens = nodes.reduce((sum, node) => sum + node.tokens, 0);
          return { logRevision: current.seq, nodes, totalTokens: tokens, surfaceTokens: tokens, surfaceDeltaTokens: 0, baseline: { kind: 'none', tokens: 0 } };
        },
      };
      env.ctx.provide('tokenMeter', meter);
      env.ctx.provide('sessions', { flush: async () => {} });
      nativeFiber = await env.ctx.plugin(runtime.BasicCompactionEngine, { auto: false, maxTokens: 4096 });
      assert.equal(nativeFiber.state, 2);
      const native = env.ctx.compaction;
      backend = await createCheckpointBackend(native, settings, runtime, wire.fetch);
      const rows = visibleRows(session, session.snapshotEvents().reduce(foldSurfaceRows, { rows: [] }).rows);
      const region = selectRegion(rows, settings, true);
      assert.ok(region);
      const before = [...session.surface.nodes];
      const agent = { ...env.agent, session, options: { provider: 'xingchi', model: 'test' } };
      const work = backend.engine.compactRegion(region.start, region.end, agent, new AbortController().signal);
      if (!valid) {
        await assert.rejects(bounded(work), /terminal response event/);
        assert.deepEqual(session.surface.nodes, before);
        assert.equal(session.snapshotEvents().filter(event => event.type === 'compaction/summary').length, 0);
        assert.ok(session.snapshotEvents().at(-1).data.error);
      } else {
        await bounded(work);
        assert.ok(session.surface.nodes.length < before.length);
        const summaries = session.snapshotEvents().filter(event => event.type === 'compaction/summary');
        assert.equal(summaries.length, 1);
        assert.equal(summaries[0].data.provider, 'xingchi');
        assert.equal(summaries[0].data.usage.totalTokens, 14);
        const replay = Session.create('native-replay', session.snapshotEvents());
        assert.deepEqual(replay.deriveMessages(), session.deriveMessages());
        assert.equal(wire.readsAfterData, 0);
      }
      assert.deepEqual(env.original.listProviders(), [{ id: 'xingchi', name: 'xingchi' }]);
    } finally { await backend?.dispose(); await nativeFiber?.dispose(); await env.dispose(); }
  }
});

export { runtime, setup, transport, historyEvents, sse, completed, bounded };
