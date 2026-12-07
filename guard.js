import { countTurns, isTurnLimitFailure, matchesProvider, needsCompaction, routeFor, selectRegion } from './policy.js';

export class TurnGuardError extends Error {
  constructor(code, message, options) { super(message, options); this.name = 'TurnGuardError'; this.code = code; }
}

// Retry only known transient failures. Provider error text sometimes carries the HTTP status
// instead of exposing it as a structured field (for example, "Xingchi API error (503)").
function failureStatus(error, code, message) {
  const direct = Number(error.status ?? error.statusCode);
  if (Number.isInteger(direct) && direct > 0) return direct;
  const fromCode = /\bHTTP_(\d{3})\b/i.exec(code)?.[1];
  const fromMessage = /\b(?:HTTP(?:\s+status)?\s*|API error\s*\()\s*(\d{3})\b/i.exec(message)?.[1];
  return Number(fromCode ?? fromMessage ?? 0);
}

export function isTransientSummaryFailure(error, ownedTimeout = false) {
  const seen = new Set();
  const descriptions = [];
  for (let current = error; current && typeof current === 'object' && !seen.has(current) && seen.size < 8; current = current.cause) {
    seen.add(current);
    const code = String(current.code ?? '');
    const message = String(current.message ?? '');
    const status = failureStatus(current, code, message);
    const detail = `${code}\n${message}`;
    const billingServiceError = /\bbilling[_\s-]*service[_\s-]*error\b/i.test(detail);
    const temporaryBillingOutage = billingServiceError && status === 503
      && /temporarily unavailable|please retry later|try again later/i.test(message);
    if (billingServiceError && !temporaryBillingOutage) return false;
    if (/\b(?:PAYMENT_REQUIRED|INSUFFICIENT_FUNDS|INSUFFICIENT_BALANCE|ACCOUNT_DISABLED|ACCOUNT_SUSPENDED)\b/i.test(detail)
      || /insufficient (?:funds|balance)|payment required|(?:account|billing).*(?:quota|balance|suspended|disabled)/i.test(detail)) return false;
    if (status >= 400 && status < 500) return false;
    if (status >= 500 && ![500, 502, 503, 504].includes(status)) return false;
    if (/(?:^|_)(?:AUTH(?:ENTICATION|ORIZATION)?|PERMISSION|FORBIDDEN|QUOTA|RATE_LIMIT|INVALID(?:_REQUEST|_API_KEY|_ARGUMENT)?|SCHEMA|TOOL_PAIRING|MAX_TOKENS|PERSIST(?:ENCE)?|COMMIT|PAYMENT_REQUIRED|INSUFFICIENT_FUNDS|INSUFFICIENT_BALANCE)(?:_|$)/i.test(code)) return false;
    if (!ownedTimeout && (/(?:^|_)(?:ABORT(?:ED)?|CANCEL(?:LED|ED)?)(?:_|$)/i.test(code) || current.name === 'AbortError')) return false;
    if ([500, 502, 503, 504].includes(status) || temporaryBillingOutage) descriptions.push('transient-server-error');
    descriptions.push(code, message);
  }
  const text = descriptions.join('\n');
  if (/\b(?:401|402|403|429)\b|invalid api[-_ ]?key|unauthori[sz]ed|authentication fails|quota.*(?:exceed|exhaust)|rate.?limit|insufficient (?:funds|balance)|payment required/i.test(text)) return false;
  return /\b(?:SUMMARY_TIMEOUT|TIMEOUT|TRANSPORT|STREAM_CLOSED|SERVER_ERROR|ETIMEDOUT|ECONNRESET|EPIPE|EAI_AGAIN|UND_ERR_CONNECT_TIMEOUT|UND_ERR_SOCKET|UND_ERR_HEADERS_TIMEOUT)\b|stream idle timeout|stream ended before (?:a )?terminal response event|stream closed without (?:a )?terminal response event|unexpected end of (?:the )?response stream|response stream ended without (?:a )?terminal event|timed?\s*out|fetch failed|socket hang up|network (?:error|request failed)|transient-server-error|\bHTTP\s*50[0234]\b|\bAPI error\s*\(\s*50[0234]\b/i.test(text);
}

function waitForRetry(signal, delayMs) {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const finish = () => {
      signal.removeEventListener('abort', abort);
      resolve();
    };
    const abort = () => {
      clearTimeout(timer);
      signal.removeEventListener('abort', abort);
      reject(signal.reason ?? new Error('Summary retry cancelled'));
    };
    const timer = setTimeout(finish, delayMs);
    signal.addEventListener('abort', abort, { once: true });
    if (signal.aborted) abort();
  });
}

// A rejected promise alone is not rollback proof: native commit appends several
// events. Require an unchanged surface and one completely closed failed bracket.
function failedAttemptIsClosed(session, firstSeq, nodes, generation) {
  if (session.surface.replaceGeneration !== generation || session.surface.nodes.length !== nodes.length || session.surface.nodes.some((seq, i) => seq !== nodes[i])) return false;
  const events = session.snapshotEvents().filter(event => event.seq >= firstSeq);
  if (events.some(event => event.type === 'compaction/summary' || (event.surfaceOp && event.surfaceOp !== 'append'))) return false;
  const starts = events.filter(event => event.type === 'compaction/start');
  const ends = events.filter(event => event.type === 'compaction/end');
  return starts.length === 1 && ends.length === 1 && starts[0].data.compactionId === ends[0].data.compactionId && Boolean(ends[0].data.error);
}

// Reconcile the tiny metadata projection with actual model-visible messages.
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
    if (!message) return { ...row, visible: false, chars: 0, calls: [], result: null };
    if (message.role !== row.role) throw new TurnGuardError('SURFACE_MISMATCH', '会话消息角色发生了变化。');
    return { ...row, visible: true, chars: JSON.stringify(message.content).length, calls: row.role === 'assistant' ? message.content.filter(block => block.type === 'tool-call').map(block => block.id) : [], result: row.role === 'tool' ? message.toolCallId : null };
  });
}

export function createGuardController({ config, rowsFor, servicesFor, logger, onCompacted = () => {} }) {
  const recovering = new WeakMap();
  const active = new WeakSet();
  const enabled = provider => matchesProvider(config, provider);

  async function reduce(agent, signal, pendingUsers, force) {
    signal.throwIfAborted();
    if (active.has(agent)) throw new TurnGuardError('BUSY', '会话正在生成摘要，请稍后继续。');
    let services;
    try {
      const suppliedServices = servicesFor(agent);
      services = suppliedServices?.then ? await suppliedServices : suppliedServices;
    } catch (error) {
      signal.throwIfAborted();
      throw new TurnGuardError('BACKEND_INIT_FAILED', '自动摘要后端初始化失败，请检查插件依赖与摘要模型配置后重试；历史未改动。', { cause: error });
    }
    signal.throwIfAborted();
    if (!services.compaction?.compactRegion) throw new TurnGuardError('NO_BACKEND', '当前代理未启用 DSH 原生摘要，轮数保护无法安全继续。');
    // Backend activation may have yielded; recheck ownership before opening a transaction.
    if (active.has(agent)) throw new TurnGuardError('BUSY', '会话正在生成摘要，请稍后继续。');
    active.add(agent);
    const deadline = Date.now() + config.summaryBudgetMs;
    let retries = 0;
    let selectionConfig = config;
    let changed = false;
    let lastFailure;
    try {
      for (let batch = 0; batch < config.maxBatches;) {
        signal.throwIfAborted();
        const rows = rowsFor(agent.session);
        const before = countTurns(rows);
        if ((!force || changed) && !needsCompaction(before, config, pendingUsers)) return changed;
        const region = selectRegion(rows, selectionConfig, force);
        if (!region) {
          if (lastFailure) throw lastFailure;
          if (force && !needsCompaction(before, config, pendingUsers)) return changed;
          throw new TurnGuardError('NO_SAFE_RANGE', '历史中没有可安全摘要的完整片段；未删除历史。');
        }
        const remaining = deadline - Date.now();
        if (remaining <= 0) throw new TurnGuardError('SUMMARY_TIMEOUT', '本次自动摘要的等待预算已用完，未摘要的历史仍然保留；请稍后重试。');
        const generation = agent.session.surface.replaceGeneration;
        const nodes = [...agent.session.surface.nodes];
        // Session.seq is the next event sequence in this installed DSH version.
        const firstSeq = agent.session.seq;
        const timeout = new AbortController();
        const waitMs = Math.min(config.summaryTimeoutMs, remaining);
        const timer = setTimeout(() => timeout.abort(new TurnGuardError('SUMMARY_TIMEOUT', `单次自动摘要等待超过 ${waitMs} 毫秒。`)), waitMs);
        let result;
        try {
          // Await native settlement even after cancellation. Never release its
          // lock with Promise.race or start a second request over an open bracket.
          result = await services.compaction.compactRegion(region.start, region.end, agent, AbortSignal.any([signal, timeout.signal]));
        } catch (error) {
          signal.throwIfAborted();
          // Preserve the settled error chain: a timer must not turn a late AUTH,
          // quota or commit failure into a transient timeout. Only cancellation
          // caused by our own deadline may bypass the cancellation-code veto.
          const failure = timeout.signal.aborted ? new TurnGuardError('SUMMARY_TIMEOUT', timeout.signal.reason.message, { cause: error }) : error;
          const didNotShrink = !timeout.signal.aborted && /^summary is not smaller than the shadowed content \(/.test(String(error?.message));
          if (!didNotShrink && !isTransientSummaryFailure(failure, timeout.signal.aborted)) throw error;
          if (!failedAttemptIsClosed(agent.session, firstSeq, nodes, generation)) throw new TurnGuardError('UNCONFIRMED_SUMMARY', '摘要事务未能确认安全结束，已停止自动重试；请检查会话状态。', { cause: error });
          lastFailure = new TurnGuardError('SUMMARY_FAILED', '自动摘要在限时重试后仍未完成；未摘要的历史已保留。请稍后重试，或检查摘要模型连接。', { cause: failure });
          if (retries >= config.maxSummaryRetries || Date.now() >= deadline) throw lastFailure;
          // A small user-only prefix can yield a longer checkpoint forever.
          // On this exact native shrink rejection, widen the complete prefix
          // within upstream-safe turn limits, retaining the content-size target.
          const retryConfig = didNotShrink
            ? { ...selectionConfig, batchModel: Math.min(70, selectionConfig.batchModel * 2), batchUser: Math.min(12, selectionConfig.batchUser * 2) }
            : { ...selectionConfig, batchModel: Math.max(1, Math.floor(selectionConfig.batchModel / 2)), batchUser: Math.max(1, Math.floor(selectionConfig.batchUser / 2)), batchChars: Math.max(1, Math.floor(selectionConfig.batchChars / 2)) };
          const retryRegion = selectRegion(rowsFor(agent.session), retryConfig, force);
          const startPosition = nodes.indexOf(region.start);
          const endPosition = nodes.indexOf(region.end);
          const retryStart = retryRegion ? nodes.indexOf(retryRegion.start) : -1;
          const retryEnd = retryRegion ? nodes.indexOf(retryRegion.end) : -1;
          const comparable = startPosition >= 0 && endPosition >= startPosition && retryStart === startPosition && retryEnd >= retryStart;
          const changedRange = comparable && (didNotShrink ? retryEnd > endPosition : retryEnd < endPosition);
          if (didNotShrink && !changedRange) throw lastFailure;
          // A transient connection failure can also affect the smallest complete
          // unit. Safe closure permits one bounded retry of that same region.
          const nextRegion = changedRange ? retryRegion : region;
          const remainingBeforeDelay = deadline - Date.now();
          if (remainingBeforeDelay <= 500) throw lastFailure;
          retries++;
          if (changedRange) selectionConfig = retryConfig;
          await waitForRetry(signal, 500);
          signal.throwIfAborted();
          if (Date.now() >= deadline) throw lastFailure;
          logger.warn(`turn guard: ${didNotShrink ? 'non-shrinking checkpoint' : 'transient summary failure'}; retry ${retries}/${config.maxSummaryRetries} after a 500 ms backoff with ${changedRange ? (didNotShrink ? 'a wider' : 'a smaller') : 'the same complete'} native region (${nextRegion.model} model / ${nextRegion.user} user / ${nextRegion.chars} content characters)`);
          continue;
        } finally {
          clearTimeout(timer);
        }
        // A current-turn native summarizer can commit a late success despite an
        // aborted signal. Verify and flush that commit before honoring cancellation.
        const after = countTurns(rowsFor(agent.session));
        if (!result || agent.session.surface.replaceGeneration <= generation || (after.model >= before.model && after.user >= before.user)) throw new TurnGuardError('NO_PROGRESS', '摘要没有减少历史轮数，已停止继续重试。');
        changed = true;
        batch++;
        lastFailure = undefined;
        try {
          if (services.sessions?.flush) await services.sessions.flush(agent.session);
        } catch (error) {
          throw new TurnGuardError('PERSIST_FAILED', '摘要已生成，但保存确认失败；已停止继续请求，请检查存储后重试。', { cause: error });
        }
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
      throw new TurnGuardError('SUMMARY_FAILED', '自动摘要未完成，已保留会话历史。请重试；若持续失败，请检查摘要模型连接或配置。', { cause: error });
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
