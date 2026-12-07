import { createRequire } from 'node:module';
import { join } from 'node:path';
import { pathToFileURL } from 'node:url';
import { countTurns, DEFAULTS, foldSurfaceRows, matchesProvider, resolveSettings, routeFor } from './policy.js';
import { createGuardController, visibleRows } from './guard.js';
import { createCheckpointBackend } from './checkpoint.js';

// Resolve shipped libraries from the running installation. Do not download,
// duplicate or vendor Cordis/DSH, or rely on another installation on PATH.
const installationAnchor = process.env.DSH_INSTALL_DIR
  ?? (process.resourcesPath ? join(process.resourcesPath, 'app.asar', 'dsh', 'node_modules', '@deepseek-ai', 'dsh') : undefined);
if (!installationAnchor) throw new Error('Cannot locate the current DSH runtime installation');
const hostRequire = createRequire(pathToFileURL(join(installationAnchor, 'package.json')));
const { default: z } = await import(pathToFileURL(hostRequire.resolve('@deepseek-ai/schemastery')).href);
const { z: stateZ } = hostRequire('zod');
const checkpointRuntime = {
  ...await import(pathToFileURL(hostRequire.resolve('@deepseek-ai/dsh-compaction-basic')).href),
  ...await import(pathToFileURL(hostRequire.resolve('@deepseek-ai/dsh-llm')).href),
  ...await import(pathToFileURL(hostRequire.resolve('@deepseek-ai/dsh-llm-pi-ai')).href),
  ...await import(pathToFileURL(hostRequire.resolve('@deepseek-ai/dsh-launch-environment')).href),
  ...await import(new URL('../../../@earendil-works/pi-ai/dist/api/openai-responses.lazy.js', pathToFileURL(hostRequire.resolve('@deepseek-ai/dsh-llm-pi-ai'))).href),
  ...await import(new URL('../../../@earendil-works/pi-ai/dist/providers/all.js', pathToFileURL(hostRequire.resolve('@deepseek-ai/dsh-llm-pi-ai'))).href),
};
checkpointRuntime.LlmRuntime = (await import(pathToFileURL(hostRequire.resolve('@deepseek-ai/dsh-llm')).href)).default;
export const name = 'xingchi-auto-compact';
export const inject = ['agents', 'sessionProjections', 'llm'];
export const Config = z.object({
  providers: z.array(z.string()).default(DEFAULTS.providers),
  modelTrigger: z.number().step(1).min(1).max(90).default(DEFAULTS.modelTrigger),
  userTrigger: z.number().step(1).min(3).max(18).default(DEFAULTS.userTrigger),
  retainModel: z.number().step(1).min(1).default(DEFAULTS.retainModel),
  retainUser: z.number().step(1).min(1).default(DEFAULTS.retainUser),
  batchModel: z.number().step(1).min(1).max(70).default(DEFAULTS.batchModel),
  batchUser: z.number().step(1).min(1).max(12).default(DEFAULTS.batchUser),
  batchChars: z.number().step(1).min(1).max(1_000_000).default(DEFAULTS.batchChars),
  maxBatches: z.number().step(1).min(1).max(32).default(DEFAULTS.maxBatches),
  maxRecoveryRetries: z.number().step(1).min(1).max(2).default(DEFAULTS.maxRecoveryRetries),
  summaryTimeoutMs: z.number().step(1).min(10).max(300_000).default(DEFAULTS.summaryTimeoutMs),
  summaryBudgetMs: z.number().step(1).min(10).max(600_000).default(DEFAULTS.summaryBudgetMs),
  maxSummaryRetries: z.number().step(1).min(0).max(2).default(DEFAULTS.maxSummaryRetries),
  summaryMaxTokens: z.number().step(1).min(1024).max(16384).default(DEFAULTS.summaryMaxTokens),
});

export function makeProjection() {
  return {
    key: 'localXingchiTurnGuardSurfaceV1',
    stateVersion: 1,
    stateSchema: stateZ.object({ rows: stateZ.array(stateZ.object({
      seq: stateZ.number().int().nonnegative(), id: stateZ.string(),
      role: stateZ.enum(['system', 'developer', 'user', 'assistant', 'tool']),
      visible: stateZ.boolean(), calls: stateZ.array(stateZ.string()), result: stateZ.string().nullable(),
    })) }),
    init: () => ({ rows: [] }),
    apply: foldSurfaceRows,
  };
}

export async function apply(ctx, input = {}) {
  const config = resolveSettings(input);
  const projection = await ctx.sessionProjections.register(makeProjection());
  const attachments = new Map();
  const active = new Set();
  let summaryCount = 0;
  const checkpointBackends = new Map();
  const servicesFor = async agent => {
    const native = ctx.get('agentPresets')?.serviceFor(agent, 'compaction') ?? agent.ctx.get('compaction');
    const sessions = agent.ctx.get('sessions') ?? ctx.get('sessions');
    // Custom backends retain their own summarization semantics. Only specialize
    // the installed Basic backend through its documented subclass hook.
    if (!(native instanceof checkpointRuntime.BasicCompactionEngine) || !native.ctx?.isolate) return { compaction: native, sessions };
    let pending = checkpointBackends.get(native);
    if (!pending) {
      pending = createCheckpointBackend(native, config, checkpointRuntime);
      checkpointBackends.set(native, pending);
      void pending.catch(() => { if (checkpointBackends.get(native) === pending) checkpointBackends.delete(native); });
    }
    const backend = await pending;
    return { compaction: backend.engine, sessions };
  };
  const controller = createGuardController({
    config,
    rowsFor: session => visibleRows(session, projection.stateOf(session).rows),
    servicesFor,
    logger: ctx.logger,
    onCompacted: () => { summaryCount++; },
  });
  const track = promise => {
    active.add(promise);
    const retire = () => { active.delete(promise); };
    void promise.then(retire, retire);
    return promise;
  };

  function attach(agent) {
    if (attachments.has(agent)) return;
    const abort = new AbortController();
    const withSignal = payload => ({ ...payload, signal: AbortSignal.any([payload.signal, abort.signal]) });
    const dispose = agent.ctx.effect(function* () {
      yield () => abort.abort(new Error('Turn guard unloaded'));
      yield agent.ctx.on('agent/pre-step', (payload, next) => track(controller.preStep(withSignal(payload), next)), { prepend: true });
      yield agent.ctx.on('agent/request-error', (payload, next) => track(controller.requestError(withSignal(payload), next)), { prepend: true });
    }, 'xingchi turn guard agent listeners');
    attachments.set(agent, { abort, dispose });
  }

  ctx.effect(() => async () => {
    for (const { abort } of attachments.values()) abort.abort(new Error('Turn guard unloaded'));
    const cleanups = [...attachments.values()].map(({ dispose }) => Promise.resolve().then(() => dispose()));
    attachments.clear();
    await Promise.allSettled(cleanups);
    await Promise.allSettled([...active]);
    await Promise.allSettled([...checkpointBackends.values()].map(async pending => {
      const backend = await pending;
      await backend.dispose();
    }));
    checkpointBackends.clear();
  }, 'xingchi turn guard lifecycle');
  ctx.on('agent/created', ({ agent }) => { attach(agent); });
  ctx.on('agent/disposed', ({ agent }) => {
    const entry = attachments.get(agent);
    if (!entry) return;
    entry.abort.abort(new Error('Agent disposed'));
    void Promise.resolve().then(() => entry.dispose()).catch(() => ctx.logger.warn('turn guard agent listener cleanup failed'));
    attachments.delete(agent);
  });
  for (const agent of ctx.agents.list()) attach(agent);

  // Human-only diagnostics. This command never sends a model request or changes history.
  ctx.inject(['commands'], commandCtx => {
    commandCtx.commands.register({
      definitionId: '@local/dsh-xingchi-auto-compact/status',
      name: 'turnguard',
      description: '查看多路由自动摘要保护状态',
      handler: async invocation => {
        const rows = visibleRows(invocation.agent.session, projection.stateOf(invocation.agent.session).rows);
        const counts = countTurns(rows);
        const provider = routeFor(invocation.agent);
        const targeted = matchesProvider(config, provider);
        let backend = false;
        let backendFailed = false;
        try {
          backend = Boolean((await servicesFor(invocation.agent)).compaction?.compactRegion);
        } catch {
          backendFailed = true;
        }
        const status = !targeted ? '当前路由不在适用范围，本会话未启用轮数保护' : backendFailed ? '摘要后端初始化失败，请检查摘要模型配置与插件日志后重试' : !backend ? '原生摘要后端不可用，当前无法执行自动摘要' : '当前会话的自动摘要保护已就绪';
        return { kind: 'success', text: `多路由自动摘要插件 v1.0.7 已加载；${status}。当前路由：${provider ?? '未选择'}；适用路由：${(config.providers.includes('*') ? '所有已选择路由（*）' : config.providers.join('、'))}；触发阈值：${config.modelTrigger} 次模型回复或 ${config.userTrigger} 条用户角色消息（会提前预留即将加入的上下文）；当前：${counts.model} 次模型回复、${counts.user} 条用户角色消息；摘要批次目标：最多 ${config.batchModel} 次模型回复、${config.batchUser} 条用户角色消息、${config.batchChars} 个内容字符（完整工具单元可能超出字符目标）；单次摘要取消期限：${config.summaryTimeoutMs / 1000} 秒；本次摘要总预算：${config.summaryBudgetMs / 1000} 秒；瞬态摘要重试上限：${config.maxSummaryRetries}（协作式取消，不是硬性墙钟限制）；原生摘要后端：${backend ? '可用' : '不可用'}；本次插件运行已完成 ${summaryCount} 个摘要批次。` };
      },
    });
  });
  ctx.logger.info(`Xingchi turn guard v1.0.7 active: providers=${config.providers.join(',')} modelTrigger=${config.modelTrigger} userTrigger=${config.userTrigger} attached=${attachments.size}`);
}
