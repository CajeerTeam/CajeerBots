import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { PrismaService } from '@cajeerbots/db';
import type { Principal } from '@cajeerbots/security';
import { SecretsService } from '../secrets/secrets.service.js';
import { AiService } from './ai.service.js';

// Real PostgreSQL + encrypted secret acceptance, executed after `prisma:deploy` in CI.
describe('1.1.1 OpenAI Integration: PostgreSQL and provider HTTP acceptance', () => {
  const prisma = new PrismaService();
  const secrets = new SecretsService(prisma);
  const ai = new AiService(prisma, secrets);
  const id = randomUUID().replaceAll('-', '');
  const actor: Principal = { id: `openai-e2e-${id}`, type: 'system', scopes: ['*'] };
  const failedActor: Principal = { id: `openai-fail-${id}`, type: 'system', scopes: ['*'] };
  const testKey = `sk-proj-e2e-${id}abcdefghijklmnopqrst`;
  let originalFetch: typeof fetch | undefined;
  let originalRate: string | undefined;
  let originalAllowed: string | undefined;
  let originalDefault: string | undefined;
  let previousConfig: string | null = null;
  let createdTestSecret = false;
  let providerCalls = 0;
  let providerStatus = 200;

  beforeAll(async () => {
    await prisma.$connect();
    const existing = await prisma.secret.findUnique({ where: { key: 'openai.api_key' } });
    if (existing) throw Error('Run OpenAI E2E only against an isolated database without production credentials');
    previousConfig = (await prisma.aiConfiguration.findUnique({ where: { id: 'openai' } }))?.model ?? null;
    await secrets.create({ key: 'openai.api_key', value: testKey, description: 'CI-only OpenAI test credential' }, actor);
    createdTestSecret = true;
    originalFetch = globalThis.fetch;
    originalRate = process.env.OPENAI_REQUESTS_PER_MINUTE;
    originalAllowed = process.env.OPENAI_ALLOWED_MODELS;
    originalDefault = process.env.OPENAI_MODEL;
    process.env.OPENAI_REQUESTS_PER_MINUTE = '2';
    process.env.OPENAI_ALLOWED_MODELS = 'gpt-6-luna,gpt-6.1-sol';
    process.env.OPENAI_MODEL = 'gpt-6-luna';
    globalThis.fetch = async (input, init) => {
      expect(input).toBe('https://api.openai.com/v1/responses');
      expect(new Headers(init?.headers).get('authorization')).toBe(`Bearer ${testKey}`);
      expect(JSON.parse(String(init?.body)).store).toBe(false);
      providerCalls++;
      if (providerStatus === 429) return new Response(JSON.stringify({ error: { message: 'do-not-log-me' } }), { status: 429, headers: { 'retry-after': '5' } });
      return new Response(JSON.stringify({ id: `resp_${providerCalls}`, status: 'completed', model: 'gpt-6-luna',
        output: [{ type: 'message', content: [{ type: 'output_text', text: 'Тест OpenAI' }] }],
        usage: { input_tokens: 11, output_tokens: 7, total_tokens: 18 } }), { status: 200 });
    };
  });
  afterAll(async () => {
    if (originalFetch) globalThis.fetch = originalFetch;
    const oldEnv: Array<[string, string | undefined]> = [['OPENAI_REQUESTS_PER_MINUTE', originalRate], ['OPENAI_ALLOWED_MODELS', originalAllowed], ['OPENAI_MODEL', originalDefault]];
    for (const [name, value] of oldEnv) {
      if (value === undefined) delete process.env[name]; else process.env[name] = value;
    }
    if (!createdTestSecret) { await prisma.$disconnect(); return; }
    await prisma.aiRequest.deleteMany({ where: { actorId: { in: [actor.id, failedActor.id] } } });
    if (previousConfig === null) await prisma.aiConfiguration.deleteMany({ where: { id: 'openai' } });
    else await prisma.aiConfiguration.update({ where: { id: 'openai' }, data: { model: previousConfig } });
    await prisma.auditLog.deleteMany({ where: { actorId: actor.id, resource: { in: ['secret','ai'] } } });
    await prisma.secret.deleteMany({ where: { key: 'openai.api_key' } });
    await prisma.$disconnect();
  });

  it('uses encrypted secret; updates model only from allowlist with transaction-backed audit', async () => {
    const stored = await prisma.secret.findUniqueOrThrow({ where: { key: 'openai.api_key' } });
    expect(stored.ciphertext).not.toContain(testKey);
    expect((await ai.configuration()).enabled).toBe(true);
    await expect(ai.updateConfiguration('unlisted-model', actor)).rejects.toThrow();
    const selected = await ai.updateConfiguration('gpt-6-luna', actor);
    expect(selected.model).toBe('gpt-6-luna');
    expect(await prisma.auditLog.count({ where: { actorId: actor.id, action: 'ai.config.update' } })).toBe(1);
  });

  it('saves token accounting, enforces per-actor quota before billing, and avoids content logs', async () => {
    const prompt = `sensitive-e2e-content-${id}`;
    const first = await ai.generate({ input: prompt, maxOutputTokens: 200 }, actor);
    expect(first.text).toBe('Тест OpenAI');
    await ai.generate({ input: 'second message', maxOutputTokens: 128 }, actor);
    const before = providerCalls;
    await expect(ai.generate({ input: 'must not be sent', maxOutputTokens: 128 }, actor)).rejects.toThrow();
    expect(providerCalls).toBe(before);
    const usage = await ai.usage(actor);
    expect(usage.completed).toBe(2);
    expect(usage.tokens.total).toBe(36);
    expect(usage.recent[0].status).toBe('completed');
    expect(JSON.stringify(usage)).not.toContain(prompt);
    expect(JSON.stringify(usage)).not.toContain(testKey);
    expect(JSON.stringify(await prisma.aiRequest.findMany({ where: { actorId: actor.id } }))).not.toContain(prompt);
  });

  it('categorizes upstream failure without persisting provider error text', async () => {
    providerStatus = 429;
    await expect(ai.generate({ input: 'error', maxOutputTokens: 64 }, failedActor)).rejects.toThrow();
    const records = await prisma.aiRequest.findMany({ where: { actorId: failedActor.id } });
    expect(records).toHaveLength(1);
    expect(records[0].status).toBe('failed');
    expect(records[0].errorCode).toBe('rate_limit');
    expect(JSON.stringify(records)).not.toContain('do-not-log-me');
  });
});
