import { BadGatewayException, BadRequestException, GatewayTimeoutException, Injectable, ServiceUnavailableException, HttpException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import type { Principal } from '@cajeerbots/security';
import { SecretsService } from '../secrets/secrets.service.js';
import { createOpenAiResponse, OpenAiTransportError } from './openai-transport.js';

type GenerateInput = { input: string; model?: string; maxOutputTokens: number };
const KEY_NAME = 'openai.api_key';
const CONFIG_ID = 'openai';
const modelPattern = /^[A-Za-z0-9][A-Za-z0-9._-]{1,100}$/;
const defaultModel = 'gpt-6-luna';

function requestsPerMinute(): number {
  const value = Number(process.env.OPENAI_REQUESTS_PER_MINUTE ?? '5');
  if (!Number.isInteger(value) || value < 1 || value > 60) throw new ServiceUnavailableException('Invalid OPENAI_REQUESTS_PER_MINUTE');
  return value;
}

function allowedModels(): string[] {
  const configured = process.env.OPENAI_ALLOWED_MODELS?.split(',').map(s => s.trim()).filter(Boolean) ?? [defaultModel];
  const unique = [...new Set(configured)];
  if (!unique.length || unique.length > 20 || unique.some(m => !modelPattern.test(m))) throw new ServiceUnavailableException('Invalid OpenAI model allowlist');
  return unique;
}

@Injectable()
export class AiService {
  constructor(private readonly prisma: PrismaService, private readonly secrets: SecretsService) {}

  private async effectiveModel() {
    const allowed = allowedModels();
    const record = await this.prisma.aiConfiguration.findUnique({ where: { id: CONFIG_ID } });
    const model = record?.model ?? process.env.OPENAI_MODEL ?? allowed[0];
    if (!allowed.includes(model)) throw new ServiceUnavailableException('Configured OpenAI model is not allowed');
    return { model, allowed };
  }

  async configuration() {
    const { model, allowed } = await this.effectiveModel();
    const keyInStore = await this.prisma.secret.findUnique({ where: { key: KEY_NAME }, select: { id: true } });
    return { enabled: Boolean(keyInStore || process.env.OPENAI_API_KEY), model, allowedModels: allowed,
      credentialSource: keyInStore ? 'encrypted_secret' : process.env.OPENAI_API_KEY ? 'environment' : 'missing' };
  }

  async updateConfiguration(model: string, actor: Principal) {
    if (!allowedModels().includes(model)) throw new BadRequestException('Model is not in OPENAI_ALLOWED_MODELS');
    await this.prisma.$transaction(async tx => {
      await tx.aiConfiguration.upsert({ where: { id: CONFIG_ID }, create: { id: CONFIG_ID, model }, update: { model } });
      await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'ai.config.update', resource: 'ai', resourceId: CONFIG_ID, metadata: { model } } });
    });
    return this.configuration();
  }

  async generate(input: GenerateInput, actor: Principal) {
    const config = await this.effectiveModel();
    const model = input.model ?? config.model;
    if (!config.allowed.includes(model)) throw new BadRequestException('Model is not in OPENAI_ALLOWED_MODELS');
    const key = await this.secrets.resolveIntegrationSecret(KEY_NAME) ?? process.env.OPENAI_API_KEY;
    if (!key) throw new ServiceUnavailableException('OpenAI API key is not configured');
    const start = Date.now();
    // Reserve usage *before* contacting OpenAI. PostgreSQL advisory lock serializes
    // concurrent requests from the same actor across API replicas. It is released
    // at transaction commit, not held while the provider processes the request.
    const reservation = await this.prisma.$transaction(async tx => {
      const lock = await tx.$queryRaw<Array<{ acquired: boolean }>>`
        SELECT pg_try_advisory_xact_lock(hashtext(${actor.id}), hashtext('cajeerbots:ai')) AS acquired`;
      if (!lock[0]?.acquired) throw new HttpException('AI request already starting', 429);
      const recent = await tx.aiRequest.count({ where: {
        actorId: actor.id, createdAt: { gte: new Date(Date.now() - 60_000) },
      } });
      if (recent >= requestsPerMinute()) throw new HttpException('AI request quota exceeded', 429);
      return tx.aiRequest.create({ data: {
        actorId: actor.id, actorType: actor.type, model, status: 'in_progress', latencyMs: 0,
      }, select: { id: true } });
    });
    // OpenAI output can be ambiguous after network failure: no automatic replay and no accidental duplicate billing.
    try {
      const result = await createOpenAiResponse({ apiKey: key, input: input.input, model, maxOutputTokens: input.maxOutputTokens });
      await this.prisma.aiRequest.update({ where: { id: reservation.id }, data: {
        model: result.model, status: 'completed', responseId: result.responseId,
        providerRequestId: result.requestId, inputTokens: result.usage.inputTokens, outputTokens: result.usage.outputTokens,
        cachedInputTokens: result.usage.cachedInputTokens, totalTokens: result.usage.totalTokens,
        latencyMs: Date.now() - start,
      } });
      return { id: result.responseId, text: result.text, model: result.model, usage: result.usage };
    } catch (error) {
      const kind = error instanceof OpenAiTransportError ? error.kind : 'internal';
      // Audit metadata contains only a category, never API keys, prompts, model output or upstream response bodies.
      try {
        await this.prisma.aiRequest.update({ where: { id: reservation.id }, data: {
          status: 'failed', errorCode: kind, latencyMs: Date.now() - start } });
      } catch { /* Preserve original provider/database error while avoiding sensitive logging. */ }
      if (!(error instanceof OpenAiTransportError)) throw error;
      switch (kind) {
        case 'auth': throw new BadGatewayException('OpenAI rejected configured credentials');
        case 'rate_limit': throw new HttpException('OpenAI rate limit exceeded', 429);
        case 'timeout': throw new GatewayTimeoutException('OpenAI response timeout');
        case 'network': case 'unavailable': throw new ServiceUnavailableException('OpenAI temporarily unavailable');
        default: throw new BadGatewayException('OpenAI returned an invalid response');
      }
    }
  }

  verifyConnection(actor: Principal) {
    return this.generate({ input: 'Reply with the single word OK.', maxOutputTokens: 128 }, actor);
  }

  async usage(actor: Principal) {
    const since = new Date(Date.now() - 30 * 24 * 60 * 60 * 1000);
    const filter = { createdAt: { gte: since }, ...(actor.scopes.includes('*') ? {} : { actorId: actor.id }) };
    const [totals, requests, recent] = await Promise.all([
      this.prisma.aiRequest.aggregate({ where: { ...filter, status: 'completed' }, _sum: { inputTokens: true, outputTokens: true, cachedInputTokens: true, totalTokens: true }, _count: true }),
      this.prisma.aiRequest.count({ where: filter }),
      this.prisma.aiRequest.findMany({ where: filter, take: 20, orderBy: { createdAt: 'desc' },
        select: { id: true, actorId: true, model: true, status: true, inputTokens: true, outputTokens: true,
          cachedInputTokens: true, totalTokens: true, errorCode: true, latencyMs: true, createdAt: true } }),
    ]);
    return { periodDays: 30, requests, completed: totals._count,
      tokens: { input: totals._sum.inputTokens ?? 0, output: totals._sum.outputTokens ?? 0,
        cachedInput: totals._sum.cachedInputTokens ?? 0, total: totals._sum.totalTokens ?? 0 }, recent };
  }
}
