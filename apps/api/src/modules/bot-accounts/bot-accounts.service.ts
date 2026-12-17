import { BadRequestException, ConflictException, ForbiddenException, Injectable, NotFoundException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import { validBotTokenRef, canAccessCommunity, type Principal } from '@cajeerbots/security';
import type { BotMode, BotProvider } from '@cajeerbots/core';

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
