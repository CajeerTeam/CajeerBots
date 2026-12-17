import test from 'node:test';
import assert from 'node:assert/strict';
import { canDelegateRoleScopes, canDelegateApiKeyScopes, grantedCommunityIds, isCommunityRoleScope } from '../packages/security/src/delegation-policy.ts';
import { canAccessCommunity } from '../packages/security/src/community-access.ts';
import { encryptSecret, decryptSecret, safeCompareSecret } from '../packages/security/src/secret-crypto.ts';
import { signJwt, verifyJwt } from '../packages/security/src/tokens.ts';

const scope = (scopes) => ({ id: 'operator', type: 'user', scopes });

test('role delegation rejects privilege escalation and platform/community scopes', () => {
  const actor = ['community:alpha', 'roles:write', 'users:write', 'settings:read'];
  assert.equal(canDelegateRoleScopes(actor, ['settings:read']), true);
  assert.equal(canDelegateRoleScopes(actor, ['settings:write']), false);
  assert.equal(canDelegateRoleScopes(actor, ['*']), false);
  assert.equal(canDelegateRoleScopes(actor, ['platform:global']), false);
  assert.equal(canDelegateRoleScopes(actor, ['community:beta']), false);
  assert.equal(canDelegateRoleScopes(actor, ['community:alpha']), false);
  assert.equal(canDelegateRoleScopes(['*'], ['platform:global']), false);
  assert.equal(canDelegateRoleScopes(['*'], ['secrets:reveal']), false);
  assert.equal(canDelegateRoleScopes(['*'], ['ai:use']), false);
  assert.equal(canDelegateRoleScopes(['*'], ['ai:manage']), false);
  assert.equal(isCommunityRoleScope('ai:use'), false);
  assert.equal(canDelegateRoleScopes(['*'], ['auth:tokens:manage']), false);
  assert.equal(canDelegateRoleScopes(['*'], ['deployment:release']), false);
  assert.equal(isCommunityRoleScope('communities:read'), false);
  assert.equal(isCommunityRoleScope('event_api:publish'), false);
  assert.equal(isCommunityRoleScope('settings:read'), true);
  assert.equal(canDelegateRoleScopes(['*'], ['*']), false);
  assert.equal(canDelegateRoleScopes(['*'], ['foo:bar']), true);
  assert.equal(canDelegateRoleScopes(['settings:read'], ['settings:read ']), false);
});

test('community grants are deduplicated and are more restrictive than wildcard scopes', () => {
  const actor = scope(['*', 'community:a', 'community:b', 'community:a', 'settings:write']);
  assert.deepEqual(grantedCommunityIds(actor.scopes), ['a', 'b']);
  assert.equal(canAccessCommunity(actor, 'a'), true);
  assert.equal(canAccessCommunity(actor, 'c'), false);
  assert.equal(canAccessCommunity(actor), false);
  assert.equal(grantedCommunityIds(['*']), null);
});

test('community-scoped API key cannot escape to different tenant or global access', () => {
  const scoped = ['*', 'community:alpha'];
  assert.equal(canDelegateApiKeyScopes(scoped, ['*', 'community:alpha']), true);
  assert.equal(canDelegateApiKeyScopes(scoped, ['settings:read']), false);
  assert.equal(canDelegateApiKeyScopes(scoped, ['*', 'community:beta']), false);
  assert.equal(canDelegateApiKeyScopes(scoped, ['*', 'community:alpha', 'community:beta']), false);
  assert.equal(canDelegateApiKeyScopes(scoped, ['community:alpha', 'platform:global']), false);
  assert.equal(canDelegateApiKeyScopes(['community:alpha', 'settings:read'], ['community:alpha', 'settings:read']), true);
  assert.equal(canDelegateApiKeyScopes(['community:alpha', 'settings:read'], ['community:alpha', 'settings:write']), false);
  assert.equal(canDelegateApiKeyScopes(['*'], ['*']), true);
  assert.equal(canDelegateApiKeyScopes(['*'], ['community:beta', 'settings:write']), true);
  assert.equal(canDelegateApiKeyScopes(['*'], []), false);
});

test('AES-GCM secret encrypt/decrypt is authenticated and wrong keys fail closed', () => {
  const key = 'production-1-'+ 'K'.repeat(48);
  const old = 'production-2-'+ 'K'.repeat(48);
  const encrypted = encryptSecret('sensitive-token-example', key);
  assert.equal(decryptSecret(encrypted, key), 'sensitive-token-example');
  assert.throws(() => decryptSecret(encrypted, old));
  assert.throws(() => decryptSecret({ ...encrypted, authTag: 'AAAAAAAAAAAAAAAAAAAAAA' }, key));
  assert.throws(() => decryptSecret({ ...encrypted, iv: 'AAA' }, key));
  assert(!JSON.stringify(encrypted).includes('sensitive-token-example'));
  assert.equal(safeCompareSecret('token', 'token'), true);
  assert.equal(safeCompareSecret('token', 'tokens'), false);
});

test('JWT signature and expiration cannot be bypassed', () => {
  const secret = 'secure-jwt-hmac-'+ 'K'.repeat(48);
  const { token } = signJwt({ sub: 'person', typ: 'user', sid: 'session', scopes: ['settings:read'] }, secret, 120);
  assert.equal(verifyJwt(token, secret)?.sub, 'person');
  assert.equal(verifyJwt(token, 'wrong-key'), null);
  assert.equal(verifyJwt(`${token}more`, secret), null);
  assert.equal(verifyJwt(signJwt({ sub:'person', typ:'user', sid:'session', scopes:['*'] }, secret, -1).token, secret), null);
});
