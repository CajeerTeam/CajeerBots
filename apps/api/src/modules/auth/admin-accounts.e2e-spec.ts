import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { randomUUID } from 'node:crypto';
import { ConflictException, ForbiddenException } from '@nestjs/common';
import { PrismaService } from '@cajeerbots/db';
import { type Principal } from '@cajeerbots/security';
import { AuthService } from './auth.service.js';

// Executes against the same PostgreSQL 17 database as the normal CI integration suite.
// This verifies persisted account state, session revocation and audit atomicity.
describe('1.0.12 Users & Permissions: administrative account acceptance', () => {
  const prisma = new PrismaService();
  const auth = new AuthService(prisma);
  const unique = randomUUID().replaceAll('-', '');
  const actor: Principal = { id: 'users-permissions-e2e', type: 'user', scopes: ['*'] };
  const limited: Principal = { id: 'scoped-test', type: 'user', scopes: ['community:test', '*', 'auth:accounts:manage'] };
  const created: string[] = [];
  beforeAll(async () => { await prisma.$connect(); });
  afterAll(async () => {
    await prisma.auditLog.deleteMany({ where: { resource: 'admin_account', resourceId: { in: created } } });
    await prisma.adminAccount.deleteMany({ where: { id: { in: created } } });
    await prisma.$disconnect();
  });

  it('creates an actual administrator, stores a password hash and persists audit', async () => {
    const email = `u-${unique}@example.invalid`;
    await expect(auth.createAdminAccount({ email, password: 'a-valid-temporary-password', scopes: ['*'] }, limited)).rejects.toBeInstanceOf(ForbiddenException);
    const account = await auth.createAdminAccount({ email, password: 'a-valid-temporary-password', scopes: ['users:read'], displayName: 'Test Admin' }, actor);
    created.push(account.id);
    expect(account).toMatchObject({ email, displayName: 'Test Admin', scopes: ['users:read'], isActive: true });
    expect(JSON.stringify(account)).not.toContain('password');
    const stored = await prisma.adminAccount.findUniqueOrThrow({ where: { id: account.id } });
    expect(stored.passwordHash).not.toContain('a-valid-temporary-password');
    expect(await prisma.auditLog.count({ where: { action: 'auth.admin.create', resourceId: account.id } })).toBe(1);
    await expect(auth.createAdminAccount({ email, password: 'another-temporary-password', scopes: ['users:read'] }, actor)).rejects.toBeInstanceOf(ConflictException);
  });

  it('prevents escalation and changing own privileges', async () => {
    const id = created[0];
    const partial: Principal = { id: 'restricted', type: 'user', scopes: ['users:read', 'auth:accounts:manage'] };
    await expect(auth.updateAdminAccount(id, { scopes: ['*'] }, partial)).rejects.toBeInstanceOf(ForbiddenException);
    await expect(auth.updateAdminAccount(id, { scopes: ['users:read'] }, { ...actor, id })).rejects.toBeInstanceOf(ForbiddenException);
  });

  it('revokes sessions when scopes change, updates audit and keeps no secrets in responses', async () => {
    const id = created[0];
    // The test session intentionally cannot be used to log in; it only verifies
    // revocation of a persisted active session at the database boundary.
    const fake = await prisma.adminSession.create({ data: { accountId: id, refreshTokenHash: `test-${unique}`, expiresAt: new Date(Date.now() + 86400000) } });
    const updated = await auth.updateAdminAccount(id, { scopes: ['users:read', 'roles:read'], displayName: 'Updated Admin' }, actor);
    expect(updated).toMatchObject({ id, scopes: ['users:read', 'roles:read'], displayName: 'Updated Admin' });
    expect((await prisma.adminSession.findUniqueOrThrow({ where: { id: fake.id } })).revokedAt).not.toBeNull();
    expect(await prisma.auditLog.count({ where: { action: 'auth.admin.update', resourceId: id } })).toBe(1);
  });

  it('deactivates another account and prevents self-deactivation', async () => {
    const id = created[0];
    await expect(auth.updateAdminAccount(id, { isActive: false }, { ...actor, id })).rejects.toBeInstanceOf(ForbiddenException);
    const result = await auth.updateAdminAccount(id, { isActive: false }, actor);
    expect(result.isActive).toBe(false);
    expect((await prisma.adminAccount.findUniqueOrThrow({ where: { id } })).isActive).toBe(false);
  });
});
