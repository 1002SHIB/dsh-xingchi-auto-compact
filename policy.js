// Pure, replayable turn accounting and bounded region selection. No transcript text is retained.
export const DEFAULTS = Object.freeze({
  providers: ['*'],
  modelTrigger: 80,
  userTrigger: 16,
  retainModel: 20,
  retainUser: 6,
  batchModel: 20,
  batchUser: 4,
  batchChars: 96_000,
  maxBatches: 8,
  maxRecoveryRetries: 1,
  summaryTimeoutMs: 180_000,
  summaryBudgetMs: 420_000,
  maxSummaryRetries: 1,
  summaryMaxTokens: 8192,
});

export function resolveSettings(input = {}) {
  const allowed = new Set(Object.keys(DEFAULTS));
  for (const key of Object.keys(input)) if (!allowed.has(key)) throw new Error(`Unknown turn guard setting: ${key}`);
  const config = { ...DEFAULTS, ...input, providers: [...(input.providers ?? DEFAULTS.providers)] };
  if (!config.providers.length || config.providers.some(p => typeof p !== 'string' || !p.trim())) throw new Error('providers must contain exact non-empty route names');
  for (const key of Object.keys(DEFAULTS).filter(k => k !== 'providers')) {
    const minimum = key === 'maxSummaryRetries' ? 0 : 1;
    if (!Number.isSafeInteger(config[key]) || config[key] < minimum) throw new Error(`${key} must be a ${minimum === 0 ? 'non-negative' : 'positive'} safe integer`);
  }
  if (config.summaryTimeoutMs < 10 || config.summaryTimeoutMs > 300_000) throw new Error('summaryTimeoutMs must be between 10 and 300000 milliseconds');
  if (config.summaryBudgetMs < 10 || config.summaryBudgetMs > 600_000) throw new Error('summaryBudgetMs must be between 10 and 600000 milliseconds');
  if (config.batchChars > 1_000_000) throw new Error('batchChars must not exceed 1000000 characters');
  if (config.summaryMaxTokens < 1024 || config.summaryMaxTokens > 16384) throw new Error('summaryMaxTokens must be between 1024 and 16384 tokens');
  if (config.maxSummaryRetries > 2) throw new Error('maxSummaryRetries must not exceed 2');
  if (config.modelTrigger > 90 || config.userTrigger > 18) throw new Error('Trigger limits must leave room below 100 model replies and the observed 20 user-message limit');
  if (config.retainModel >= config.modelTrigger || config.retainUser + 1 >= config.userTrigger) throw new Error('Retention must be smaller than the trigger');
  if (config.batchModel > 70 || config.batchUser > 12) throw new Error('Summary batches must stay below 71 model replies and 14 user messages');
  if (config.maxBatches > 32 || config.maxRecoveryRetries > 2) throw new Error('Compaction and retry budgets must remain bounded');
  return Object.freeze(config);
}

export function matchesProvider(config, provider) {
  return typeof provider === 'string' && provider.trim().length > 0
    && (config.providers.includes('*') || config.providers.includes(provider));
}

export function countTurns(rows) {
  let model = 0;
  let user = 0;
  for (const row of rows) {
    if (!row.visible) continue;
    if (row.role === 'assistant') model++;
    else if (row.role === 'user') user++;
  }
  return { model, user };
}

export function needsCompaction(counts, config, pendingUsers = 0) {
  return counts.model >= config.modelTrigger || counts.user + pendingUsers >= config.userTrigger;
}

// The registry drives this fold over the log. Surface replacements must use position,
// because a newly appended checkpoint has a higher seq than its retained following tail.
export function foldSurfaceRows(state, event) {
  const roles = { 'system/message': 'system', 'developer/message': 'developer', 'user/message': 'user', 'assistant/message': 'assistant', 'tool/result': 'tool' };
  const role = roles[event.type];
  if (!role) return state;
  const message = event.type === 'user/message' ? event.data : event.data.message;
  if (!message || typeof message.id !== 'string' || message.role !== role || !Array.isArray(message.content)) throw new Error('Invalid surface message metadata');
  const row = {
    seq: event.seq,
    id: message.id,
    role,
    visible: role === 'user' || role === 'tool' || message.content.length > 0,
    calls: role === 'assistant' ? message.content.filter(b => b.type === 'tool-call').map(b => b.id) : [],
    result: role === 'tool' ? message.toolCallId : null,
  };
  if (event.surfaceOp === 'append') return { rows: [...state.rows, row] };
  const op = event.surfaceOp;
  if (!op || op.op !== 'replace') throw new Error('Surface event lacks a canonical operation');
  const start = state.rows.findIndex(r => r.seq === op.startSeq);
  const end = state.rows.findIndex(r => r.seq === op.endSeq);
  if (start < 0 || end < start) throw new Error('Replacement is outside the current positional surface');
  return { rows: [...state.rows.slice(0, start), row, ...state.rows.slice(end + 1)] };
}

function balancedCuts(rows) {
  const open = new Set();
  const cuts = [true];
  for (const row of rows) {
    for (const id of row.calls) {
      if (typeof id !== 'string' || !id || open.has(id)) throw new Error('Corrupt or repeated outstanding tool call');
      open.add(id);
    }
    if (row.role === 'tool') {
      if (!open.delete(row.result)) throw new Error('Orphan tool result; refusing to select a summary range');
    }
    cuts.push(open.size === 0);
  }
  return cuts;
}

// Keep as much of the recent suffix as fits both retention budgets. Never include
// the final surface node in a summary. An unfinished tool unit stays wholly intact.
export function selectRegion(rows, config, recovery = false) {
  if (rows.length < 3) return null;
  const start = rows[0].role === 'system' ? 1 : 0;
  const keepModel = recovery ? Math.min(8, config.retainModel) : config.retainModel;
  const keepUser = recovery ? Math.min(3, config.retainUser) : config.retainUser;
  let tail = rows.length;
  let model = 0;
  let user = 0;
  for (let i = rows.length - 1; i >= start; i--) {
    const row = rows[i];
    const nextModel = model + Number(row.visible && row.role === 'assistant');
    const nextUser = user + Number(row.visible && row.role === 'user');
    if (i < rows.length - 1 && (nextModel > keepModel || nextUser > keepUser)) break;
    model = nextModel;
    user = nextUser;
    tail = i;
  }
  if (tail <= start) return null;
  const cuts = balancedCuts(rows);
  while (tail > start && !cuts[tail]) tail--;
  if (tail <= start || !cuts[start]) return null;
  let selectedModel = 0;
  let selectedUser = 0;
  let visible = 0;
  let chars = 0;
  let candidate = null;
  for (let i = start; i < tail; i++) {
    const row = rows[i];
    selectedModel += Number(row.visible && row.role === 'assistant');
    selectedUser += Number(row.visible && row.role === 'user');
    visible += Number(row.visible);
    chars += row.visible ? (row.chars ?? 0) : 0;
    if (selectedModel > config.batchModel || selectedUser > config.batchUser) break;
    // Prefer the last complete prefix inside the content target. If the first
    // useful balanced unit alone exceeds it, keep that entire unit: splitting a
    // tool call/result or refusing every future attempt would strand history.
    if (chars > config.batchChars && candidate) break;
    if (cuts[i + 1] && visible >= 2 && (selectedModel > 0 || selectedUser > 1)) {
      candidate = { start: rows[start].seq, end: row.seq, model: selectedModel, user: selectedUser, chars };
      if (chars >= config.batchChars) break;
    }
  }
  return candidate;
}

export function isTurnLimitFailure(failure) {
  // Inspect only known error wrappers, with a fixed node budget and cycle protection.
  // Match only the specific upstream marker, never a generic 400, quota or token limit.
  const pending = [failure];
  const seen = new Set();
  for (let index = 0; index < pending.length && seen.size < 16; index++) {
    const current = pending[index];
    if (!current || typeof current !== 'object' || seen.has(current)) continue;
    seen.add(current);
    if ([current.code, current.message].some(value => typeof value === 'string' && /\bsession_turn_limit_exceeded\b/i.test(value))) return true;
    pending.push(current.cause, current.error);
  }
  return false;
}

export function routeFor(agent, selection) {
  return selection?.provider ?? agent.model?.current()?.provider ?? agent.session.requestHeader()?.config?.provider ?? agent.options?.provider;
}
