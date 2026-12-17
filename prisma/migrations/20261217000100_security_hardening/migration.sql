-- Update the four stock maintenance jobs after 1.0.2 without reseeding operator data.
-- Custom jobs, custom payloads and explicit non-stock version targets are left intact.
UPDATE "scheduled_jobs" AS j
SET "payload" = jsonb_set(j."payload", '{version}', '"1.0.3"'::jsonb),
    "updatedAt" = CURRENT_TIMESTAMP
FROM (VALUES
  ('maintenance.release_gates', '{"channel":"stable","rootDir":"."}'::jsonb),
  ('maintenance.integration_smoke', '{"suiteCode":"mvp-smoke","channel":"stable","dryRun":true}'::jsonb),
  ('maintenance.security_audit', '{"channel":"stable","persist":true}'::jsonb),
  ('maintenance.rc_readiness', '{"channel":"stable","rootDir":".","persist":true}'::jsonb)
) AS stock(code, payload_without_version)
WHERE j."code" = stock.code
  AND j."handler" = stock.code
  AND j."type" = 'built_in'
  AND j."payload"->>'version' IN ('1.0.2')
  AND (j."payload" - 'version') = stock.payload_without_version;


-- Revoke pre-existing platform grants from community-role assignments (including
-- built-in owner/admin seeded by 1.0.2). Otherwise old grants survive new API
-- validation. Emit one audit entry for every affected role, preserving the
-- exact list of revoked scopes for operator review.
WITH candidates AS (
  SELECT rp."roleId", rp."permissionId", p."scope"
  FROM "role_permissions" rp
  JOIN "permissions" p ON p."id" = rp."permissionId"
  WHERE p."scope" IN ('*', 'platform:global')
     OR (position(':' IN p."scope") > 0 AND split_part(p."scope", ':', 1) IN (
          'community', 'auth', 'secrets', 'security', 'security_audit', 'system', 'audit', 'config', 'deployment', 'release_gates', 'release_candidate', 'integration_tests', 'import_export', 'backups', 'observability', 'contracts', 'docs', 'updates', 'registry', 'storage', 'devtools', 'communities', 'extensions', 'webhooks', 'outbox', 'event_api', 'scheduler'
        ))
),
removed AS (
  DELETE FROM "role_permissions" rp
  USING candidates c
  WHERE rp."roleId" = c."roleId" AND rp."permissionId" = c."permissionId"
  RETURNING rp."roleId", rp."permissionId"
)
INSERT INTO "audit_logs" ("actorId", "actorType", "action", "resource", "resourceId", "metadata")
SELECT 'migration:1.0.3', 'system', 'role.permissions.revoke_platform', 'role', r."roleId",
       jsonb_build_object('removedScopes', jsonb_agg(c."scope" ORDER BY c."scope"))
FROM removed r
JOIN candidates c ON c."roleId" = r."roleId" AND c."permissionId" = r."permissionId"
GROUP BY r."roleId";
