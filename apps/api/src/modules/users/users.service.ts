import { ConflictException, ForbiddenException, Injectable, NotFoundException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import { canDelegateRoleScopes, type Principal } from '@cajeerbots/security';
import type { BotProvider } from '@cajeerbots/core';

@Injectable()
export class UsersService {
  constructor(private readonly prisma: PrismaService) {}

  list(communityId: string) {
    return this.prisma.user.findMany({
      where: { communityId },
      orderBy: { createdAt: 'desc' },
      include: { roles: { include: { role: { include: { permissions: { include: { permission: true } } } } } } },
    });
  }

  async get(communityId: string, id: string) {
    const user = await this.prisma.user.findFirst({
      where: { id, communityId },
      include: { roles: { include: { role: { include: { permissions: { include: { permission: true } } } } } } },
    });
    if (!user) throw new NotFoundException('Пользователь не найден');
    return user;
  }

  async create(communityId: string, data: { provider: BotProvider; externalId: string; username?: string; displayName?: string; locale: string }, actor: Principal) {
    try {
      return await this.prisma.$transaction(async (tx) => {
        const user = await tx.user.create({ data: { communityId, ...defined(data) } });
        await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'user.create', resource: 'user', resourceId: user.id, metadata: { communityId, provider: data.provider, externalId: data.externalId } as never } });
        return user;
      });
    } catch (error) {
      if (isUniqueError(error)) throw new ConflictException('Пользователь с таким provider/externalId уже существует');
      throw error;
    }
  }

  async update(communityId: string, id: string, data: Partial<{ username: string; displayName: string; locale: string }>, actor: Principal) {
    return this.prisma.$transaction(async (tx) => {
      const existing = await tx.user.findFirst({ where: { id, communityId } });
      if (!existing) throw new NotFoundException('Пользователь не найден');
      const user = await tx.user.update({ where: { id }, data: defined(data) });
      await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'user.update', resource: 'user', resourceId: id, metadata: { communityId, fields: Object.keys(data) } as never } });
      return user;
    });
  }

  async assignRole(communityId: string, userId: string, input: { roleId?: string; roleCode?: string }, actor: Principal) {
    return this.prisma.$transaction(async (tx) => {
      const user = await tx.user.findFirst({ where: { id: userId, communityId }, select: { id: true } });
      if (!user) throw new NotFoundException('Пользователь не найден');
      const role = await tx.role.findFirst({
        where: input.roleId ? { id: input.roleId, communityId } : { communityId, code: input.roleCode ?? '' },
        include: { permissions: { include: { permission: true } } },
      });
      if (!role) throw new NotFoundException('Роль не найдена');
      if (!canDelegateRoleScopes(actor.scopes, role.permissions.map((item) => item.permission.scope))) {
        throw new ForbiddenException('Нельзя назначить роль с недоступными полномочиями');
      }
      const relation = await tx.userRole.upsert({
        where: { userId_roleId: { userId, roleId: role.id } },
        create: { userId, roleId: role.id }, update: {},
      });
      await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'user.role.assign', resource: 'user', resourceId: userId, metadata: { communityId, roleId: role.id, roleCode: role.code } as never } });
      return relation;
    });
  }

  async removeRole(communityId: string, userId: string, roleId: string, actor: Principal) {
    return this.prisma.$transaction(async (tx) => {
      const user = await tx.user.findFirst({ where: { id: userId, communityId }, select: { id: true } });
      if (!user) throw new NotFoundException('Пользователь не найден');
      const role = await tx.role.findFirst({ where: { id: roleId, communityId }, include: { permissions: { include: { permission: true } } } });
      if (!role) throw new NotFoundException('Роль не найдена');
      if (!canDelegateRoleScopes(actor.scopes, role.permissions.map((item) => item.permission.scope))) {
        throw new ForbiddenException('Нельзя снимать роль с недоступными полномочиями');
      }
      await tx.userRole.delete({ where: { userId_roleId: { userId, roleId } } });
      await tx.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action: 'user.role.remove', resource: 'user', resourceId: userId, metadata: { communityId, roleId } as never } });
      return { removed: true, userId, roleId };
    });
  }

  private audit(actor: Principal, action: string, resourceId: string, metadata: Record<string, unknown>) {
    return this.prisma.auditLog.create({ data: { actorId: actor.id, actorType: actor.type, action, resource: 'user', resourceId, metadata: metadata as never } });
  }
}

function defined<T extends Record<string, unknown>>(value: T): T {
  return Object.fromEntries(Object.entries(value).filter(([, entry]) => entry !== undefined)) as T;
}

function isUniqueError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && (error as { code?: string }).code === 'P2002';
}
