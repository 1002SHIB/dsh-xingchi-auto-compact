import { countTurns, isTurnLimitFailure, needsCompaction, routeFor, selectRegion } from './policy.js';

export class TurnGuardError extends Error {
  constructor(code, message, options) { super(message, options); this.name = 'TurnGuardError'; this.code = code; }
}

// Reconcile the tiny metadata projection with actual model-visible messages. Empty
// native nodes remain positional; message-content projections preserve identity.
export function visibleRows(session, projectedRows) {
  const seqs = session.surface.nodes;
  if (seqs.length !== projectedRows.length || seqs.some((seq, i) => seq !== projectedRows[i].seq)) throw new TurnGuardError('SURFACE_MISMATCH', '轮数保护的历史索引尚未同步。');
  const messages = session.deriveMessages();
  const byId = new Map(messages.map(message => [message.id, message]));
  if (byId.size !== messages.length) throw new TurnGuardError('DUPLICATE_ID', '会话含重复消息标识，无法安全选择摘要范围。');
  const ids = new Set(projectedRows.map(row => row.id));
  if (ids.size !== projectedRows.length || messages.some(message => !ids.has(message.id))) throw new TurnGuardError('SURFACE_MISMATCH', '会话消息与摘要索引不一致。');
  return projectedRows.map(row => {
    const message = byId.get(row.id);
    if (!message) return { ...row, visible: false, calls: [], result: null };
    if (message.role !== row.role) throw new TurnGuardError('SURFACE_MISMATCH', '会话消息角色发生了变化。');
    return { ...row, visible: true, calls: row.role === 'assistant' ? message.content.filter(block => block.type === 'tool-call').map(block => block.id) : [], result: row.role === 'tool' ? message.toolCallId : null };
  });
}

export function createGuardController({ config, rowsFor, servicesFor, logger, onCompacted = () => {} }) {
  const recovering = new WeakMap();
  const active = new WeakSet();
  const enabled = provider => config.providers.includes(provider);

  async function reduce(agent, signal, pendingUsers, force) {
    signal.throwIfAborted();
    if (active.has(agent)) throw new TurnGuardError('BUSY', '会话正在生成摘要，请稍后继续。');
    const services = servicesFor(agent);
    if (!services.compaction?.compactRegion) throw new TurnGuardError('NO_BACKEND', '当前代理未启用 DSH 原生摘要，轮数保护无法安全继续。');
    active.add(agent);
    let changed = false;
    try {
      for (let batch = 0; batch < config.maxBatches; batch++) {
        signal.throwIfAborted();
        const rows = rowsFor(agent.session);
        const before = countTurns(rows);
        if ((!force || changed) && !needsCompaction(before, config, pendingUsers)) return changed;
        const region = selectRegion(rows, config, force);
        if (!region) {
          if (force && !needsCompaction(before, config, pendingUsers)) return changed;
          throw new TurnGuardError('NO_SAFE_RANGE', '历史中没有可安全摘要的完整片段；未删除历史。');
        }
        const generation = agent.session.surface.replaceGeneration;
        const result = await services.compaction.compactRegion(region.start, region.end, agent, signal);
        signal.throwIfAborted();
        const after = countTurns(rowsFor(agent.session));
        if (!result || agent.session.surface.replaceGeneration <= generation || (after.model >= before.model && after.user >= before.user)) throw new TurnGuardError('NO_PROGRESS', '摘要没有减少历史轮数，已停止继续重试。');
        changed = true;
        if (services.sessions?.flush) await services.sessions.flush(agent.session);
        signal.throwIfAborted();
        logger.info(`turn guard: ${before.model} model / ${before.user} user -> ${after.model} model / ${after.user} user; native summary committed`);
        onCompacted({ before, after, recovery: force, summarySeq: result.summarySeq });
      }
      const remaining = countTurns(rowsFor(agent.session));
      if (needsCompaction(remaining, config, pendingUsers)) throw new TurnGuardError('BATCH_BUDGET', '历史积压较多，本次安全摘要批次已用完；已生成的摘要已保留，请重试继续。');
      return changed;
    } catch (error) {
      signal.throwIfAborted();
      if (error instanceof TurnGuardError) throw error;
      throw new TurnGuardError('SUMMARY_FAILED', '自动摘要未完成，已保留会话历史。请重试；若持续失败，请检查当前模型是否可用。', { cause: error });
    } finally {
      active.delete(agent);
    }
  }

  return {
    async preStep(payload, next) {
      const targeted = enabled(routeFor(payload.agent, payload.modelSelection));
      if (targeted) {
        payload.signal.throwIfAborted();
        const pendingUsers = payload.messages.filter(message => message.role === 'user').length + 1;
        // Run before native token-pressure listeners so a resumed backlog cannot
        // make the native backend send an over-turn-limit summary first.
        if (needsCompaction(countTurns(rowsFor(payload.agent.session)), config, pendingUsers)) await reduce(payload.agent, payload.signal, pendingUsers, false);
      }
      const decision = await next();
      if (decision.kind !== 'enter' || !targeted) return decision;
      payload.signal.throwIfAborted();
      // Recheck final admitted messages; preserve every native decision property.
      const pendingUsers = decision.messages.filter(message => message.role === 'user').length + 1;
      if (needsCompaction(countTurns(rowsFor(payload.agent.session)), config, pendingUsers)) await reduce(payload.agent, payload.signal, pendingUsers, false);
      return decision;
    },
    async requestError(payload, next) {
      if (payload.signal.aborted || !enabled(payload.provider) || !isTurnLimitFailure(payload.failure)) return next();
      const key = `${payload.turn}:${payload.step}`;
      const prior = recovering.get(payload.agent);
      const count = prior?.key === key ? prior.count : 0;
      if (count >= config.maxRecoveryRetries) return next();
      recovering.set(payload.agent, { key, count: count + 1 });
      const generation = payload.agent.session.surface.replaceGeneration;
      try {
        const changed = await reduce(payload.agent, payload.signal, 1, true);
        payload.signal.throwIfAborted();
        if (changed && payload.agent.session.surface.replaceGeneration > generation) return { kind: 'retry' };
      } catch (error) {
        if (payload.signal.aborted) return next();
        logger.warn(`turn guard recovery did not complete (${error instanceof TurnGuardError ? error.code : 'UNKNOWN'}); preserving upstream failure`);
      }
      return next();
    },
  };
}
