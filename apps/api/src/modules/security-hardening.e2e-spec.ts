import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { ForbiddenException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import { type Principal } from '@cajeerbots/security';
import { CommunitiesService } from './communities/communities.service.js';
import { RolesService } from './roles/roles.service.js';
import { UsersService } from './users/users.service.js';
import { SettingsService } from './settings/settings.service.js';
import { SecretsService } from './secrets/secrets.service.js';

// Runs in CI against PostgreSQL 17 after prisma:deploy. These are real persistence
// operations, not mocked controller responses or schema-only tests.
describe('1.0.3 security hardening: PostgreSQL acceptance', () => {
  const prisma = new PrismaService();
  const owner: Principal = { id: 'security-test-owner', type: 'system', scopes: ['*'] };
  const id = randomUUID().replaceAll('-', '');
  const key = `security_${id}`;
  let first = '';
  let second = '';

  beforeAll(async () => {
    await prisma.$connect();
    const a = await prisma.community.create({ data: { slug: `hardening-a-${id}`, title: 'Hardening A', language: 'ru' } });
    const b = await prisma.community.create({ data: { slug: `hardening-b-${id}`, title: 'Hardening B', language: 'ru' } });
    first = a.id; second = b.id;
  });

  afterAll(async () => {
    await prisma.secret.deleteMany({ where: { key } });
    await prisma.community.deleteMany({ where: { id: { in: [first, second].filter(Boolean) } } });
    await prisma.$disconnect();
  });

  it('lists only authorized communities, even with tenant-scoped wildcard', async () => {
    const service = new CommunitiesService(prisma);
    const tenant: Principal = { id: 'tenant', type: 'api_key', scopes: [`community:${first}`, '*', 'communities:read'] };
    const rows = await service.list(tenant);
    expect(rows.map((row) => row.id)).toEqual([first]);
    expect(await service.list(owner)).toEqual(expect.arrayContaining([expect.objectContaining({ id: first }), expect.objectContaining({ id: second })]));
    expect(() => service.list({ ...tenant, scopes: ['communities:read'] })).toThrow(ForbiddenException);
  });

  it('saves setting, its prior value and its audit atomically under concurrent updates', async () => {
    const service = new SettingsService(prisma);
    const settingKey = `harden-${id}`;
    await Promise.all([0, 1, 2].map((n) => service.upsert(first, settingKey, n, owner, `write-${n}`)));
    const setting = await service.get(first, settingKey);
    expect([0, 1, 2]).toContain(setting.value);
    const history = await service.history(first, settingKey);
    expect(history).toHaveLength(3);
    expect(new Set(history.map((row) => row.newValue))).toEqual(new Set([0, 1, 2]));
    const audits = await prisma.auditLog.findMany({ where: { action: 'setting.upsert', resourceId: setting.id } });
    expect(audits).toHaveLength(3);
  });

  it('encrypts credentials, archives previous version, never logs token fragments', async () => {
    const service = new SecretsService(prisma);
    const firstValue = `secret-first-${id}`;
    const secondValue = `secret-next-${id}`;
    const created = await service.upsert({ key, value: firstValue, reason: 'E2E create' }, owner);
    expect(created.version).toBe(1);
    const raw = await prisma.secret.findUniqueOrThrow({ where: { key } });
    expect(raw.ciphertext).not.toContain(firstValue);
    const rotated = await service.rotate(key, { value: secondValue, reason: 'E2E rotate' }, owner);
    expect(rotated.version).toBe(2);
    const revealed = await service.reveal(key, owner);
    expect(revealed.value).toBe(secondValue);
    expect(revealed.masked).toBe('••••');
    expect(await service.history(key)).toHaveLength(1);
    const audit = await prisma.auditLog.findMany({ where: { resource: 'secret', resourceId: raw.id } });
    expect(audit.map((entry) => entry.action)).toEqual(expect.arrayContaining(['secret.create', 'secret.update', 'secret.reveal']));
    expect(JSON.stringify(audit)).not.toContain(firstValue);
    expect(JSON.stringify(audit)).not.toContain(secondValue);
  });

  it('creates secrets exactly once and never uses rotation to create absent secrets', async () => {
    const service = new SecretsService(prisma);
    const uniqueKey = `create_only_${id}`;
    const neverUsedKey = `absent_${id}`;
    try {
      const created = await service.create({ key: uniqueKey, value: 'initial-secure-value' }, owner);
      expect(created.version).toBe(1);
      await expect(service.create({ key: uniqueKey, value: 'overwritten-secret' }, owner)).rejects.toThrow();
      expect((await service.reveal(uniqueKey, owner)).value).toBe('initial-secure-value');
      await expect(service.rotate(neverUsedKey, { value: 'must-not-create' }, owner)).rejects.toThrow();
      expect(await prisma.secret.findUnique({ where: {key: neverUsedKey} })).toBeNull();
      expect(await prisma.secretHistory.count({ where: { secret: {key:uniqueKey} } })).toBe(0);
    } finally {
      await prisma.secret.deleteMany({ where: { key: { in: [uniqueKey, neverUsedKey] } } });
    }
  });

  it('blocks unauthorized role assignment, allows delegated role and records audit', async () => {
    const roles = new RolesService(prisma);
    const users = new UsersService(prisma);
    const user = await users.create(first, { provider: 'telegram', externalId: `user-${id}`, locale: 'ru' }, owner);
    const role = await roles.create(first, { code: `tester-${id}`, title: 'Test Viewer', priority: 100, scopes: ['users:read'] }, owner);
    const actor: Principal = { id: 'operator', type: 'user', scopes: [`community:${first}`, 'users:write'] };
    await expect(users.assignRole(first, user.id, { roleId: role.id }, actor)).rejects.toThrow(ForbiddenException);
    await expect(roles.setPermissions(first, role.id, ['secrets:reveal'], owner)).rejects.toThrow(ForbiddenException);
    const permitted: Principal = { ...actor, scopes: [...actor.scopes, 'users:read'] };
    const assignment = await users.assignRole(first, user.id, { roleId: role.id }, permitted);
    expect(assignment.userId).toBe(user.id);
    expect(await prisma.auditLog.count({ where: { action: 'user.role.assign', resourceId: user.id } })).toBe(1);
  });
});
