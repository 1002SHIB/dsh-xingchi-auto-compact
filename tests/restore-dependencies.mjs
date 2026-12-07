import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { createCheckpointBackend } from '../checkpoint.js';
import { createGuardController } from '../guard.js';
import { countTurns, foldSurfaceRows, resolveSettings } from '../policy.js';
// Load the installed ESM/CJS bridge sequentially; concurrent top-level imports
// race schemastery's synchronous require of cosmokit under Electron.
const host = createRequire(pathToFileURL(join(process.env.DSH_INSTALL_DIR, 'package.json')));
const { Context, Service } = await import(pathToFileURL(host.resolve('@deepseek-ai/cordis')).href);
const { Session } = await import(pathToFileURL(host.resolve('@deepseek-ai/dsh-session')).href);
const plugin = await import('../index.js');
const { runtime, setup, transport, historyEvents, sse, bounded } = await import('./responses.mjs');
const config = resolveSettings({ modelTrigger: 30 });

async function fixture(replyCount) {
  const wire = transport(historyEvents().map(sse).join(''), { open: true });
  const env = await setup(wire.fetch);
  const saved = Session.create(`saved-${replyCount}`);
  let id = 0;
  const append = (role, text) => {
    const message = { id: `restore-${id++}`, role, content: [{ type: 'text', text }], source: role === 'assistant' ? { kind: 'model', provider: 'xingchi', model: 'test' } : role === 'system' ? { kind: 'system-prompt' } : { kind: 'user' } };
    saved.append(`${role}/message`, role === 'user' ? message : { message, ...(role === 'assistant' ? { turn: 1, step: id, stream: [] } : {}) }, { surfaceOp: 'append' });
  };
  if (replyCount) {
    append('system', 'Historical system instructions');
    saved.append('request/header', { reason: 'initial', header: { config: { provider: 'xingchi', model: 'test' } } });
    saved.append('turn/start', { turn: 1 });
    for (let i = 0; i < replyCount; i++) {
      if (i % 5 === 0) append('user', 'Historical user goal and constraints. '.repeat(100));
      append('assistant', 'Completed work, identifiers and pending action. '.repeat(100));
    }
    saved.append('turn/end', { turn: 1, reason: { kind: 'completed' } });
  }
  const savedSnapshot = JSON.stringify(saved.snapshotEvents());
  const session = Session.create(`restored-${replyCount}`, saved.snapshotEvents());
  session.append('turn/start', { turn: replyCount ? 2 : 1 });
  let flushes = 0;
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
  env.ctx.provide('sessions', { flush: async () => { flushes++; } });
  const nativeFiber = await env.ctx.plugin(runtime.BasicCompactionEngine, { auto: false, maxTokens: 4096 });
  assert.equal(nativeFiber.state, 2);
  const native = env.ctx.compaction;
  const agent = { ctx: new Context(), session, options: { provider: 'xingchi', model: 'test' }, model: { current: () => ({ provider: 'xingchi', model: 'test' }) } };
  env.ctx.provide('agents', { list: () => [agent] });
  // The production preset registry is a Service. A plain object here would
  // bypass Cordis's traced return values and hide the missing dependency.
  class PresetRegistry extends Service {
    constructor(ctx) { super(ctx, 'agentPresets'); }
    serviceFor() { return native; }
  }
  const registryFiber = await env.ctx.plugin(PresetRegistry);
  env.ctx.provide('sessionProjections', { register: async () => ({ stateOf: current => current.snapshotEvents().reduce(foldSurfaceRows, { rows: [] }) }) });
  let pluginFiber;
  return {
    ...env, wire, agent, native, saved, savedSnapshot,
    flushes: () => flushes,
    activate: async () => { pluginFiber = await env.ctx.plugin(plugin, { modelTrigger: 30 }); assert.equal(pluginFiber.state, 2); },
    dispose: async () => { await pluginFiber?.dispose(); await registryFiber.dispose(); await nativeFiber.dispose(); await env.dispose(); },
  };
}

const payloadFor = agent => ({ agent, signal: new AbortController().signal, messages: [], modelSelection: { provider: 'xingchi', model: 'test' }, turn: 2, step: 1 });

test('Cordis reproduces the legacy missing-llm dependency through a traced native service', async () => {
  const env = await fixture(30);
  let consumer;
  try {
    let failure;
    consumer = await env.ctx.plugin({
      name: 'legacy-dependency-reproduction',
      inject: ['agents', 'sessionProjections'],
      async apply(ctx) {
        const native = ctx.get('agentPresets').serviceFor(env.agent, 'compaction');
        try { await createCheckpointBackend(native, config, runtime, env.wire.fetch); }
        catch (error) { failure = error; }
      },
    });
    assert.equal(failure?.message, 'cannot get property "llm" without inject');
    assert.equal(env.wire.requests.length, 0);
    assert.equal(JSON.stringify(env.saved.snapshotEvents()), env.savedSnapshot);
  } finally { await consumer?.dispose(); await env.dispose(); }
});

test('the actual plugin resumes a saved backlog through strict Cordis injection and preserves replay', async () => {
  const env = await fixture(30);
  const previousFetch = globalThis.fetch;
  globalThis.fetch = env.wire.fetch;
  try {
    await env.activate();
    const decision = { kind: 'enter', messages: [], startsRequestSeries: true };
    let admitted = 0;
    const result = await bounded(env.agent.ctx.waterfall('agent/pre-step', payloadFor(env.agent), () => { admitted++; return decision; }));
    assert.equal(result, decision);
    assert.equal(admitted, 1);
    assert.equal(env.wire.requests.length, 1);
    assert.equal(env.flushes(), 1);
    const events = env.agent.session.snapshotEvents();
    assert.equal(events.filter(event => event.type === 'compaction/summary').length, 1);
    assert.ok(countTurns(events.reduce(foldSurfaceRows, { rows: [] }).rows).model < 30);
    assert.deepEqual(Session.create('replay-restored-backlog', events).deriveMessages(), env.agent.session.deriveMessages());
    assert.equal(JSON.stringify(env.saved.snapshotEvents()), env.savedSnapshot);
    assert.deepEqual(env.original.listProviders(), [{ id: 'xingchi', name: 'xingchi' }]);
  } finally { globalThis.fetch = previousFetch; await env.dispose(); }
});

test('a fresh conversation admits its step without initializing or calling the summary backend', async () => {
  const env = await fixture(0);
  const previousFetch = globalThis.fetch;
  globalThis.fetch = async () => { throw new Error('fresh conversation must not make a summary request'); };
  try {
    await env.activate();
    const decision = { kind: 'enter', messages: [], startsRequestSeries: true };
    assert.equal(await env.agent.ctx.waterfall('agent/pre-step', payloadFor(env.agent), () => decision), decision);
    assert.equal(env.wire.requests.length, 0);
    assert.equal(env.flushes(), 0);
    assert.equal(env.agent.session.snapshotEvents().filter(event => event.type.startsWith('compaction/')).length, 0);
  } finally { globalThis.fetch = previousFetch; await env.dispose(); }
});

test('backend initialization failure has a specific diagnostic and preserves history without admitting the step', async () => {
  const env = await fixture(30);
  try {
    const cause = new Error('backend dependency unavailable');
    const before = JSON.stringify(env.agent.session.snapshotEvents());
    let admitted = false;
    for (const servicesFor of [() => { throw cause; }, async () => { throw cause; }]) {
      const controller = createGuardController({ config, rowsFor: current => current.snapshotEvents().reduce(foldSurfaceRows, { rows: [] }).rows, servicesFor, logger: { info() {}, warn() {} } });
      await assert.rejects(controller.preStep(payloadFor(env.agent), () => { admitted = true; return { kind: 'enter', messages: [] }; }), error => error.code === 'BACKEND_INIT_FAILED' && error.cause === cause);
    }
    assert.equal(admitted, false);
    assert.equal(JSON.stringify(env.agent.session.snapshotEvents()), before);
    assert.equal(env.wire.requests.length, 0);
  } finally { await env.dispose(); }
});

test('caller cancellation during backend initialization retains its original reason', async () => {
  const env = await fixture(30);
  try {
    const abort = new AbortController();
    const reason = new Error('caller cancelled resumed conversation');
    const controller = createGuardController({ config, rowsFor: current => current.snapshotEvents().reduce(foldSurfaceRows, { rows: [] }).rows, servicesFor: async () => { abort.abort(reason); throw new Error('initialization interrupted'); }, logger: { info() {}, warn() {} } });
    await assert.rejects(controller.preStep({ ...payloadFor(env.agent), signal: abort.signal }, () => ({ kind: 'enter', messages: [] })), error => error === reason);
    assert.equal(env.wire.requests.length, 0);
  } finally { await env.dispose(); }
});
