// Platform-wide permissions cannot be injected into community roles, even by a
// wildcard principal. Community roles are not administrative API credentials.
const platformOnlyPrefixes = [
  'auth:', 'ai:', 'secrets:', 'security:', 'security_audit:', 'system:', 'audit:',
  'config:', 'deployment:', 'release_gates:', 'release_candidate:',
  'integration_tests:', 'import_export:', 'backups:', 'observability:',
  'contracts:', 'docs:', 'updates:', 'registry:', 'storage:', 'devtools:',
  'communities:', 'extensions:', 'webhooks:', 'outbox:', 'event_api:', 'scheduler:',
];

/** Community roles must never become a way to mint platform or cross-tenant privileges. */
export function canDelegateRoleScopes(actorScopes: readonly string[], requestedScopes: readonly string[]): boolean {
  const elevated = actorScopes.includes('*');
  return requestedScopes.every((scope) =>
    scope.length > 0 && scope.length <= 120 && scope === scope.trim() &&
    scope !== '*' && scope !== 'platform:global' && !scope.startsWith('community:') &&
    !platformOnlyPrefixes.some((prefix) => scope.startsWith(prefix)) &&
    (elevated || actorScopes.includes(scope))
  );
}

/** A community grant also restricts wildcard principals; no implicit unrestricted fallback. */
export function grantedCommunityIds(scopes: readonly string[]): string[] | null {
  const grants = scopes.filter((scope) => scope.startsWith('community:')).map((scope) => scope.slice('community:'.length)).filter(Boolean);
  return grants.length > 0 ? Array.from(new Set(grants)) : null;
}

/** API keys must not escape the community boundary of the issuing principal. */
export function canDelegateApiKeyScopes(actorScopes: readonly string[], requestedScopes: readonly string[]): boolean {
  const actorGrants = grantedCommunityIds(actorScopes);
  const requestedGrants = grantedCommunityIds(requestedScopes);
  if (requestedScopes.length === 0 || !requestedScopes.every((scope) => scope.length > 0 && scope.length <= 120 && scope === scope.trim())) return false;
  if (actorGrants !== null) {
    if (requestedGrants === null || !requestedGrants.every((id) => actorGrants.includes(id))) return false;
    if (requestedScopes.includes('platform:global')) return false;
  }
  return actorScopes.includes('*') || requestedScopes.every((scope) => actorScopes.includes(scope));
}

/** Validate role scope originating from migrations, backups, seed and import files. */
export function isCommunityRoleScope(scope: string): boolean {
  return canDelegateRoleScopes(['*'], [scope]);
}


/** An administrator cannot mint a broader platform identity or escape a community grant. */
export function canDelegateAdminScopes(actorScopes: readonly string[], requestedScopes: readonly string[]): boolean {
  if (!requestedScopes.length || !requestedScopes.every((scope) =>
    scope.length > 0 && scope.length <= 120 && scope === scope.trim())) return false;
  const actorGrants = grantedCommunityIds(actorScopes);
  const targetGrants = grantedCommunityIds(requestedScopes);
  if (actorGrants !== null) {
    if (targetGrants === null || !targetGrants.every((id) => actorGrants.includes(id))) return false;
    if (requestedScopes.includes('platform:global') || requestedScopes.includes('*')) return false;
  }
  return actorScopes.includes('*') || requestedScopes.every((scope) => actorScopes.includes(scope));
}
