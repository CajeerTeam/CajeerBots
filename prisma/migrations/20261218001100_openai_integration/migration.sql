-- API credentials remain encrypted in the existing secrets table.
CREATE TABLE "ai_configurations" (
  "id" TEXT NOT NULL,
  "model" TEXT NOT NULL,
  "updatedAt" TIMESTAMP(3) NOT NULL,
  CONSTRAINT "ai_configurations_pkey" PRIMARY KEY ("id")
);

CREATE TABLE "ai_requests" (
  "id" TEXT NOT NULL,
  "actorId" TEXT NOT NULL,
  "actorType" TEXT NOT NULL,
  "model" TEXT NOT NULL,
  "status" TEXT NOT NULL,
  "responseId" TEXT,
  "providerRequestId" TEXT,
  "inputTokens" INTEGER NOT NULL DEFAULT 0,
  "outputTokens" INTEGER NOT NULL DEFAULT 0,
  "cachedInputTokens" INTEGER NOT NULL DEFAULT 0,
  "totalTokens" INTEGER NOT NULL DEFAULT 0,
  "latencyMs" INTEGER NOT NULL,
  "errorCode" TEXT,
  "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
  CONSTRAINT "ai_requests_pkey" PRIMARY KEY ("id")
);
CREATE INDEX "ai_requests_actorId_createdAt_idx" ON "ai_requests"("actorId", "createdAt");
CREATE INDEX "ai_requests_status_createdAt_idx" ON "ai_requests"("status", "createdAt");

-- Only advance untouched built-in jobs; never overwrite operator schedules or custom payloads.
UPDATE "scheduled_jobs" AS j
SET "payload" = jsonb_set(j."payload", '{version}', '"1.1.1"'::jsonb),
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
  AND j."payload" ->> 'version' = '1.1.0'
  AND (j."payload" - 'version') = stock.payload_without_version;
