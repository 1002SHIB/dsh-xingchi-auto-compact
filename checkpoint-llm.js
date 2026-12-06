import { terminalResponsesFetch } from './responses.js';

const levels = ['off', 'minimal', 'low', 'medium', 'high', 'xhigh', 'max'];

// Read the live, already validated entry, including profile overlays. Never read
// or rewrite profile files, copy a secret into config, or replace a public route.
export function configuredResponsesProfile(ctx, llm, provider) {
  const directory = llm.listConfigurableProviders?.().find(entry => entry.provider === provider);
  if (!directory) return;
  const entries = ctx.get('configEditor')?.configuration?.() ?? [];
  const entry = entries.find(item => item.entry.options.id === directory.settingsNs)?.entry
    ?? ctx.root.loader?.resolve(directory.settingsNs);
  if (entry?.options.name !== '@deepseek-ai/dsh-llm-pi-ai') return;
  const providers = entry.fiber?.effectiveConfig?.providers?.get?.();
  const profile = providers?.[provider];
  if (profile?.api !== 'openai-responses' || !profile.baseURL || !profile.models?.length) return;
  // A keyless route may use pi-ai's durable login store. Leave that mode with
  // its owning adapter rather than silently replacing it with an empty store.
  if (!profile.apiKeyEnv && !Object.keys(profile.headers ?? {}).some(name => name.toLowerCase() === 'authorization')) return;
  return { profile, entry };
}

// This path deliberately specializes hand-declared API-key routes only. Native
// catalog/OAuth providers retain their own auth and model implementations.
export function checkpointProfile(provider, source, api, fetcher) {
  const models = source.models.map(entry => {
    const efforts = entry.reasoningEfforts;
    const reasoning = Boolean(efforts && typeof efforts === 'object');
    const thinkingLevelMap = reasoning ? Object.fromEntries(levels.flatMap(level => {
      const wire = efforts[level];
      return level === 'off' && wire === null ? [] : [[level, wire ?? null]];
    })) : undefined;
    return {
      id: entry.id, name: entry.name ?? entry.id, provider, api: 'openai-responses', baseUrl: source.baseURL,
      input: entry.input?.length ? [...entry.input] : [...source.defaultInput ?? ['text']],
      contextWindow: entry.contextWindow ?? source.defaultContextWindow ?? 1_000_000,
      maxTokens: entry.maxTokens ?? source.defaultMaxTokens ?? 128_000,
      cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0 },
      reasoning, ...(thinkingLevelMap ? { thinkingLevelMap } : {}),
      compat: { ...source.compat, ...entry.compat },
    };
  });
  const fixedFetch = terminalResponsesFetch(fetcher);
  return {
    ...source, provider, displayName: source.displayName ?? provider,
    streamIdleTimeoutMs: source.streamIdleTimeoutMs ?? 300_000,
    maxRequestImageBytes: source.maxRequestImageBytes ?? 20 * 1024 * 1024,
    maxRequestImages: source.maxRequestImages ?? 50,
    imageOffloadCountQuantum: source.imageOffloadCountQuantum ?? 10,
    requestImagePixelBudget: source.requestImagePixelBudget ?? 2048 * 2048,
    requestImageMaxBytes: source.requestImageMaxBytes ?? 1024 * 1024,
    configuredMaxTokens: new Map(source.models.filter(model => model.maxTokens !== undefined).map(model => [model.id, model.maxTokens])),
    modelErrors: new Map(),
    piProvider: {
      id: provider, name: source.displayName ?? provider, baseUrl: source.baseURL,
      auth: { apiKey: { name: provider, resolve: async ({ credential }) => ({ auth: credential?.key === undefined ? {} : { apiKey: credential.key }, source: provider }) } },
      getModels: () => models,
      stream: (model, context, options) => api.stream(model, context, { ...options, fetch: fixedFetch }),
      streamSimple: (model, context, options) => api.streamSimple(model, context, { ...options, fetch: fixedFetch }),
    },
  };
}

export async function createCheckpointLlm(ctx, original, runtime, fetcher) {
  const scope = ctx.isolate('llm');
  const fiber = await scope.plugin(runtime.LlmRuntime);
  if (fiber.state !== 2 || !scope.get('llm')) {
    await fiber.dispose();
    throw new Error('Private checkpoint LLM service could not activate');
  }
  const fixed = scope.get('llm');
  const registrations = new Map();
  const catalog = new Set(runtime.builtinProviders().map(provider => provider.id));
  let disposed = false;
  return {
    async prepareCall(request, signal, configure) {
      if (disposed) throw new Error('Checkpoint LLM was disposed');
      const configured = configuredResponsesProfile(ctx, original, request.provider);
      if (!configured || catalog.has(request.provider)) return original.prepareCall(request, signal, configure);
      // Capture the entire effective profile before any await. PiAiAdapter then
      // freezes the provider/model/endpoint generation until this call settles.
      const source = structuredClone(configured.profile);
      const profile = checkpointProfile(request.provider, source, runtime.openAIResponsesApi(), fetcher);
      const profiles = new Map([[request.provider, profile]]);
      const adapter = new runtime.PiAiAdapter({
        profiles: () => profiles,
        // Only hand-declared routes enter here, so no provider-native OAuth or
        // ambient auth is needed. Explicit credentials still use the host seam.
        auth: undefined,
        resolveApiKey: async (_provider, captured) => {
          if (captured.apiKeyEnv === undefined) return undefined;
          const credentials = ctx.get('credentials');
          const hit = credentials ? (await credentials.resolve(captured.apiKeyEnv))?.value : runtime.launchEnvironmentOf(ctx).get(captured.apiKeyEnv)?.value;
          if (!hit) throw new runtime.LlmError(`No credential for checkpoint provider "${request.provider}"`, 'MISSING_CREDENTIAL');
          return runtime.assertUsableApiKey(hit, 'xingchi-auto-compact', captured.apiKeyEnv);
        },
        prepareHeaders: (metadata, headers) => ctx.waterfall('llm-pi-ai/request-headers', metadata, headers, () => headers),
        resolveAttachments: () => ctx.get('attachments'),
        resolveImageAccess: (attachments, ref) => runtime.resolveImageAttachmentAccess(attachments, hostPath => ctx.get('fs')?.processPathFromHostPath(hostPath), ref),
      });
      // Registration is private to this llm service. Existing prepared calls
      // retain their old adapter when the next call installs a new snapshot.
      registrations.get(request.provider)?.();
      registrations.set(request.provider, fixed.registerAdapter([request.provider], adapter));
      return fixed.prepareCall(request, signal, configure);
    },
    dispose: async () => {
      disposed = true;
      for (const dispose of registrations.values()) dispose();
      registrations.clear();
      await fiber.dispose();
    },
  };
}
