import { ConflictException, ForbiddenException, Injectable, NotFoundException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import { allPermissionScopes, canDelegateRoleScopes, permissionDescriptions, type Principal, type PermissionScope } from '@cajeerbots/security';

@Injectable()
export class RolesService {
  constructor(private readonly prisma: PrismaService) {}

  async listPermissions() {
    await this.ensureKnownPermissions();
    return this.prisma.permission.findMany({ orderBy: { scope: 'asc' } });
  }

  list(communityId: string) {
    return this.prisma.role.findMany({
      where: { communityId },
      orderBy: [{ priority: 'asc' }, { code: 'asc' }],
      include: { permissions: { include: { permission: true } }, users: true },
    });
  }

  async get(communityId: string, id: string) {
    const role = await this.prisma.role.findFirst({
      where: { id, communityId },
      include: { permissions: { include: { permission: true } } },
    });
    if (!role) throw new NotFoundException('Роль не найдена');
    return role;
  }

  async create(communityId: string, input: { code: string; title: string; priority: number; scopes: string[] }, actor: Principal) {
    assertDelegable(actor, input.scopes);
    await this.ensureKnownPermissions(input.scopes);
    try {
      const role = await this.prisma.$transaction(async (tx) => {
        const created = await tx.role.create({ data: { communityId, code: input.code, title: input.title, priority: input.priority } });
        const permissions = await tx.permission.findMany({ where: { scope: { in: input.scopes } } });
        await tx.rolePermission.createMany({ data: permissions.map((permission) => ({ roleId: created.id, permissionId: permission.id })) });
        await tx.auditLog.create({ data: auditData(actor, 'role.create', created.id, { communityId, code: input.code, scopes: input.scopes }) });
        return created;
      });
      return this.get(communityId, role.id);
    } catch (error) {
      if (isUniqueError(error)) throw new ConflictException('Роль с таким code уже существует');
      throw error;
    }
  }

  async setPermissions(communityId: string, roleId: string, scopes: string[], actor: Principal) {
    assertDelegable(actor, scopes);
    await this.ensureKnownPermissions(scopes);
    await this.prisma.$transaction(async (tx) => {
      const role = await tx.role.findFirst({ where: { communityId, id: roleId } });
      if (!role) throw new NotFoundException('Роль не найдена');
      const existing = await tx.rolePermission.findMany({ where: { roleId }, include: { permission: true } });
      assertDelegable(actor, existing.map((entry) => entry.permission.scope));
      const permissions = await tx.permission.findMany({ where: { scope: { in: scopes } } });
      await tx.rolePermission.deleteMany({ where: { roleId } });
      await tx.rolePermission.createMany({ data: permissions.map((permission) => ({ roleId, permissionId: permission.id })) });
      await tx.auditLog.create({ data: auditData(actor, 'role.permissions.set', roleId, { communityId, scopes }) });
    });
    return this.get(communityId, roleId);
  }

  private async ensureKnownPermissions(extraScopes: string[] = []) {
    const scopes = Array.from(new Set([...allPermissionScopes(), ...extraScopes]));
    for (const scope of scopes) {
      const description = permissionDescriptions[scope as PermissionScope] ?? `Пользовательский scope: ${scope}`;
      await this.prisma.permission.upsert({ where: { scope }, create: { scope, description }, update: { description } });
    }
  }
}

function assertDelegable(actor: Principal, scopes: string[]): void {
  if (!canDelegateRoleScopes(actor.scopes, scopes)) throw new ForbiddenException('Нельзя назначать, изменять или делегировать отсутствующие либо платформенные полномочия');
}

function auditData(actor: Principal, action: string, resourceId: string, metadata: Record<string, unknown>) {
  return { actorId: actor.id, actorType: actor.type, action, resource: 'role', resourceId, metadata: metadata as never };
}

function isUniqueError(error: unknown): boolean {
  return typeof error === 'object' && error !== null && 'code' in error && (error as { code?: string }).code === 'P2002';
}
