/** Minimal, dependency-free Responses API transport. No credentials or prompts are logged. */
export type OpenAiUsage = { inputTokens: number; outputTokens: number; cachedInputTokens: number; totalTokens: number };
export type OpenAiResult = { responseId: string; text: string; model: string; usage: OpenAiUsage; requestId: string | null };

export class OpenAiTransportError extends Error {
  readonly kind: 'auth' | 'rate_limit' | 'unavailable' | 'timeout' | 'invalid_response' | 'network';
  readonly retryAfterSeconds?: number;
  constructor(kind: 'auth' | 'rate_limit' | 'unavailable' | 'timeout' | 'invalid_response' | 'network',
    retryAfterSeconds?: number) {
    super(`OpenAI ${kind}`);
    this.name = 'OpenAiTransportError';
    this.kind = kind; this.retryAfterSeconds = retryAfterSeconds;
  }
}

const MAX_UPSTREAM_BYTES = 1024 * 1024;
const MAX_INPUT_BYTES = 32 * 1024;
const RESPONSE_URL = 'https://api.openai.com/v1/responses';

type FetchFn = typeof fetch;
type RequestData = { apiKey: string; model: string; input: string; maxOutputTokens: number; timeoutMs?: number };

async function limitedJson(response: Response): Promise<unknown> {
  if (Number(response.headers.get('content-length') ?? '0') > MAX_UPSTREAM_BYTES) throw new OpenAiTransportError('invalid_response');
  if (!response.body) throw new OpenAiTransportError('invalid_response');
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let length = 0;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      length += value.byteLength;
      if (length > MAX_UPSTREAM_BYTES) throw new OpenAiTransportError('invalid_response');
      chunks.push(value);
    }
  } finally { reader.releaseLock(); }
  const buffer = new Uint8Array(length);
  let offset = 0;
  for (const chunk of chunks) { buffer.set(chunk, offset); offset += chunk.byteLength; }
  try { return JSON.parse(new TextDecoder('utf-8', { fatal: true }).decode(buffer)); }
  catch { throw new OpenAiTransportError('invalid_response'); }
}

const plain = (value: unknown): value is Record<string, unknown> => Boolean(value) && typeof value === 'object' && !Array.isArray(value);
const safeTokenCount = (value: unknown): number => Number.isSafeInteger(value) && (value as number) >= 0 ? value as number : 0;
function textFromOutput(data: Record<string, unknown>): string {
  if (!Array.isArray(data.output)) return '';
  return data.output.flatMap((item: unknown) => plain(item) && item.type === 'message' && Array.isArray(item.content)
    ? item.content.filter((part: unknown) => plain(part) && part.type === 'output_text' && typeof part.text === 'string').map((part: Record<string, unknown>) => part.text as string)
    : []).join('');
}

export async function createOpenAiResponse(request: RequestData, fetchFn: FetchFn = fetch): Promise<OpenAiResult> {
  if (!/^sk-[^\s]{12,}$/.test(request.apiKey)) throw new OpenAiTransportError('auth');
  if (!/^[a-zA-Z0-9][a-zA-Z0-9._-]{1,100}$/.test(request.model) ||
      !request.input.trim() || Buffer.byteLength(request.input, 'utf8') > MAX_INPUT_BYTES ||
      !Number.isInteger(request.maxOutputTokens) || request.maxOutputTokens < 16 || request.maxOutputTokens > 2048) {
    throw new OpenAiTransportError('invalid_response');
  }
  const timeoutMs = Math.max(1000, Math.min(120000, request.timeoutMs ?? 30000));
  let response: Response;
  try {
    response = await fetchFn(RESPONSE_URL, {
      method: 'POST', redirect: 'manual', signal: AbortSignal.timeout(timeoutMs),
      headers: { authorization: `Bearer ${request.apiKey}`, 'content-type': 'application/json', accept: 'application/json' },
      body: JSON.stringify({ model: request.model, input: request.input, max_output_tokens: request.maxOutputTokens,
        store: false, tools: [], metadata: { application: 'cajeerbots' } }),
    });
  } catch (error) {
    if (error instanceof Error && (error.name === 'TimeoutError' || error.name === 'AbortError')) throw new OpenAiTransportError('timeout');
    throw new OpenAiTransportError('network');
  }
  if (response.status === 401 || response.status === 403) throw new OpenAiTransportError('auth');
  if (response.status === 429) {
    const retry = Number(response.headers.get('retry-after'));
    throw new OpenAiTransportError('rate_limit', Number.isFinite(retry) && retry >= 0 ? Math.min(Math.ceil(retry), 60) : undefined);
  }
  if (response.status >= 500) throw new OpenAiTransportError('unavailable');
  if (response.status !== 200 || response.redirected) throw new OpenAiTransportError('invalid_response');
  const raw = await limitedJson(response);
  if (!plain(raw) || typeof raw.id !== 'string' || raw.status !== 'completed' || !plain(raw.usage)) throw new OpenAiTransportError('invalid_response');
  const text = textFromOutput(raw);
  if (!text.trim() || text.length > 200000) throw new OpenAiTransportError('invalid_response');
  const usage = raw.usage;
  const inputTokens = safeTokenCount(usage.input_tokens);
  const outputTokens = safeTokenCount(usage.output_tokens);
  return { responseId: raw.id, model: typeof raw.model === 'string' ? raw.model : request.model,
    text, requestId: response.headers.get('x-request-id'),
    usage: { inputTokens, outputTokens, cachedInputTokens: plain(usage.input_tokens_details) ? safeTokenCount(usage.input_tokens_details.cached_tokens) : 0,
      totalTokens: safeTokenCount(usage.total_tokens) || inputTokens + outputTokens } };
}
