import { BadGatewayException, BadRequestException, ConflictException, ForbiddenException, Injectable, NotFoundException } from '@nestjs/common';
import { randomBytes } from 'node:crypto';
import { PrismaService } from '@cajeerbots/db';
import { validBotTokenRef, canAccessCommunity, type Principal } from '@cajeerbots/security';
import type { BotMode, BotProvider } from '@cajeerbots/core';
import { encryptSecretForStorage } from '../secrets/secrets.service.js';
import { CredentialVerificationError, verifyProviderIdentity } from './provider-identity.js';

@Injectable()
export class BotAccountsService {
  constructor(private readonly prisma: PrismaService) {}

  list(communityId: string) {
    return this.prisma.botAccount.findMany({ where: { communityId }, orderBy: { createdAt: 'desc' }, omit: { tokenRef: true } });
  }

  async get(communityId: string, id: string) {
    const account = await this.prisma.botAccount.findFirst({ where: { id, communityId }, omit: { tokenRef: true } });
    if (!account) throw new NotFoundException('Bot account не найден');
    return account;
  }

  /** Verify with the live provider, then persist credentials, account and audit atomically. */
  async connect(communityId: string, input: { provider: BotProvider; mode: BotMode; token: string; externalId?: string }, actor: Principal) {
    if (!canAccessCommunity(actor)) throw new ForbiddenException('Управление credentials доступно только platform admin');
    const identity = await checkedIdentity(input);
    const key = managedBotSecretKey(communityId, input.provider);
    const encrypted = encryptSecretForStorage(input.token);
    try {
      return await this.prisma.$transaction(async (tx) => {
        // Missing community must fail before creating an orphan secret.
        const community = await tx.community.findUnique({ where: { id: communityId }, select: { id: true } });
        if (!community) throw new NotFoundException('Сообщество не найдено');
        // Runtime cannot safely poll the same provider identity from two accounts.
        const duplicate = await tx.botAccount.findFirst({ where: { provider: input.provider, externalId: identity.externalId }, select: { id: true } });
        if (duplicate) throw new ConflictException('Этот бот уже подключён к платформе');
        await tx.secret.create({ data: { key, description: `Managed ${input.provider} bot credential`, ...encrypted } });
        const account = await tx.botAccount.create({ data: {
          communityId, provider: input.provider, mode: input.mode,
          externalId: identity.externalId, username: identity.username,
          tokenRef: `secret:${key}`, isActive: false,
        }, omit: { tokenRef: true } });
        await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'bot_account.connect', resource: 'bot_account', resourceId: account.id, metadata: { communityId, provider: input.provider, mode: input.mode } as never } });
        return account;
      });
    } catch (error) {
      if (isUniqueError(error)) throw new ConflictException('Этот бот уже подключён к сообществу');
      throw error;
    }
  }

  /** Replace the credential without ever returning plaintext or invalidating an unrelated bot. */
  async replaceCredentials(communityId: string, id: string, input: { token: string }, actor: Principal) {
    if (!canAccessCommunity(actor)) throw new ForbiddenException('Управление credentials доступно только platform admin');
    const previous = await this.prisma.botAccount.findFirst({ where: { id, communityId } });
    if (!previous) throw new NotFoundException('Bot account не найден');
    if (!previous.externalId) throw new ConflictException('У аккаунта отсутствует проверенный provider ID');
    await checkedIdentity({ provider: previous.provider, mode: previous.mode, externalId: previous.externalId, token: input.token });
    const key = managedBotSecretKey(communityId, previous.provider);
    const encrypted = encryptSecretForStorage(input.token);
    return this.prisma.$transaction(async (tx) => {
      await tx.secret.create({ data: { key, description: `Managed ${previous.provider} bot credential`, ...encrypted } });
      const changed = await tx.botAccount.updateMany({
        where: { id, communityId, tokenRef: previous.tokenRef, provider: previous.provider, externalId: previous.externalId, mode: previous.mode },
        data: { tokenRef: `secret:${key}` },
      });
      if (changed.count !== 1) throw new ConflictException('Настройки бота изменились. Повторите операцию');
      // Delete only a private, unreferenced managed secret; never remove shared refs.
      const oldRef = previous.tokenRef;
      const managedPrefix = `secret:bot.${communityId}.${previous.provider}.`;
      if (oldRef?.startsWith(managedPrefix)) {
        const stillUsed = await tx.botAccount.count({ where: { tokenRef: oldRef } });
        if (stillUsed === 0) await tx.secret.deleteMany({ where: { key: oldRef.slice('secret:'.length) } });
      }
      await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'bot_account.credentials.rotate', resource: 'bot_account', resourceId: id, metadata: { communityId, provider: previous.provider } as never } });
      return tx.botAccount.findUniqueOrThrow({ where: { id }, omit: { tokenRef: true } });
    });
  }

  async create(
    communityId: string,
    data: { provider: BotProvider; mode: BotMode; externalId?: string; username?: string; tokenRef?: string; isActive: boolean },
    actor: Principal,
  ) {
    if (!canAccessCommunity(actor)) throw new ForbiddenException('Настройка bot credentials доступна только platform admin');
    if (data.tokenRef && !validBotTokenRef(data.provider, data.tokenRef, communityId)) throw new BadRequestException('Invalid provider token reference');
    try {
      return await this.prisma.$transaction(async (tx) => {
        const account = await tx.botAccount.create({ data: { communityId, ...defined(data) }, omit: { tokenRef: true } });
        await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'bot_account.create', resource: 'bot_account', resourceId: account.id, metadata: { communityId, provider: data.provider, mode: data.mode } as never } });
        return account;
      });
    } catch (error) {
      if (isUniqueError(error)) throw new ConflictException('Bot account с таким community/provider/externalId уже существует');
      throw error;
    }
  }

  async update(
    communityId: string,
    id: string,
    data: Partial<{ mode: BotMode; externalId: string; username: string; tokenRef: string; isActive: boolean }>,
    actor: Principal,
  ) {
    if (!canAccessCommunity(actor)) throw new ForbiddenException('Изменение bot accounts доступно только platform admin');
    return this.prisma.$transaction(async (tx) => {
      const existing = await tx.botAccount.findFirst({ where: { id, communityId } });
      if (!existing) throw new NotFoundException('Bot account не найден');
      if (data.tokenRef && !validBotTokenRef(existing.provider, data.tokenRef, communityId)) throw new BadRequestException('Invalid provider token reference');
      if (existing.provider === 'discord' && data.mode === 'webhook') throw new BadRequestException('Discord Gateway использует только polling');
      const account = await tx.botAccount.update({ where: { id }, data: defined(data), omit: { tokenRef: true } });
      await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'bot_account.update', resource: 'bot_account', resourceId: id, metadata: { communityId, fields: Object.keys(data) } as never } });
      return account;
    });
  }

  async setActive(communityId: string, id: string, isActive: boolean, actor: Principal) {
    return this.update(communityId, id, { isActive }, actor);
  }

}

function defined<T extends Record<string, unknown>>(value: T): T {
  return Object.fromEntries(Object.entries(value).filter(([, entry]) => entry !== undefined)) as T;
}

function isUniqueError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && (error as { code?: string }).code === 'P2002';
}

function managedBotSecretKey(communityId: string, provider: BotProvider): string {
  // community/provider scoped and unpredictable. Compatible with validBotTokenRef().
  return `bot.${communityId}.${provider}.${randomBytes(16).toString('hex')}`;
}

async function checkedIdentity(input: Parameters<typeof verifyProviderIdentity>[0]) {
  try { return await verifyProviderIdentity(input); }
  catch (error) {
    if (error instanceof CredentialVerificationError) {
      if (error.unavailable) throw new BadGatewayException(error.message);
      throw new BadRequestException(error.message);
    }
    throw error;
  }
}
