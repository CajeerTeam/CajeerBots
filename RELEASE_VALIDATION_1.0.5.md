# CajeerBots 1.0.5 — CI/CD & Release Automation

## Scope

Production release automation extends the existing real API, Bot Runtime, Worker, CLI, PostgreSQL and Redis. This version does not claim GA: the pilot remains limited to **5 communities and 10 bot accounts**, and release publication is **blocked** until complete tests, security scans, actual disposable production rehearsal, and Ed25519 verification succeed.

## What runs in CI

1. `pnpm install --frozen-lockfile`, schema validation, workspace build, typecheck, lint, unit, integration and E2E tests.
2. Locked dependency audit. High/Critical findings or an incomplete audit abort the release.
3. Build the runtime image once from the exact Git commit, with `org.opencontainers.image.revision=$GITHUB_SHA`.
4. Validate the runtime inventory in that exact image and prepare the historical RC6, independently verified 1.0.0, and exact-source 1.0.4 images.
5. Run the full production rehearsal, including queue durability, upgrade, backup/restore and **1.0.4 → 1.0.5** with new writes after migration.
6. Generate CycloneDX SBOM and scan the exact rehearsed runtime image with Trivy (High/Critical blockers).
7. Export that tested image as `.image.tar.gz`, sign the six bound assets with Ed25519, and verify signature, SHA-256 checksums, image ID, source revision and evidence.
8. Re-verify the saved artifact in a separate publication job, upload the same image to GHCR, pull it back, verify the image ID and registry digest, then publish the exact ten verified release assets to GitHub Releases. No second Docker build in publish.

The repository must have protected `main` and protected GitHub environment **release**, with `RELEASE_ED25519_PRIVATE_KEY` (PKCS#8 private key) and `RELEASE_ED25519_PUBLIC_KEY` (SPKI public key) provisioned independently. Do not copy production keys into the repository. The publishing job needs `contents:write` and `packages:write` and is limited to explicit workflow dispatch on `CajeerTeam/CajeerBots` `main`.

## Required inputs for signed release

Run **Stable verified release artifacts** (`.github/workflows/release-hardening.yml`) with:

- `baseline_ref`: exact immutable commit SHA of 1.0.0-rc.6.
- `previous_104_sha`: exact immutable source commit SHA of version 1.0.4 (not a moving branch and not this release's SHA).
- `events`: at least 1,000 per load phase.

For a standalone dress rehearsal, use `.github/workflows/production-rehearsal.yml` with the same baseline references. The signing key and release artefact are not created by dry-run tests.

## Security and interrupted publication

- The publisher verifies the trusted public key, Ed25519 manifest signature, evidence, Docker archive and checksum list **before** calling GitHub or Docker.
- The version tag is created only at the signed commit. If a valid tag is already present without a release, a retry can safely create the corresponding draft; a tag referencing a different commit aborts.
- Interrupted GitHub draft uploads can resume by checking each already uploaded asset size and SHA-256 (or downloading assets if the API omits a digest). Existing assets are **never clobbered**. Published releases cannot be republished/overwritten.
- GHCR publication refuses to change an existing version tag with an unexpected image ID; the remote image is pulled and checked against the rehearsed image. Deploy using the returned `ghcr.io/...@sha256:` digest, not a mutable version tag.
- If a publish step fails, the draft remains unpublished. Retry the same signed commit using the identical verified artifacts. If a mismatch is detected, investigate manually rather than force-replace a tag or asset.

## Upgrade from 1.0.4

On a disposable copy of production, take a full backup, preserve `SECRETS_ENCRYPTION_KEY`, and verify restore **before** upgrading.

```bash
pnpm install --frozen-lockfile
pnpm prisma:validate
pnpm build
pnpm typecheck
pnpm lint
pnpm test:release-automation
pnpm test:e2e
```

The migration `prisma/migrations/20261217000300_release_automation/migration.sql` updates only unmodified, built-in maintenance scheduled job payloads from 1.0.4 to 1.0.5, preserving schedules and custom overrides. Apply migrations after the backup via a controlled migration job, not while old app writers are running. For verified pilot images use the existing signed-image `pilot:upgrade` flow:

```bash
pnpm pilot:upgrade PROJECT /absolute/path/.env.production cajeerbots:OLD_IMAGE /absolute/path/backup cajeerbots-1.0.5-verified-directory /absolute/path/release-public.pem 5 10
```

This command backs up the old instance, verifies the signed release, upgrades the application and checks readiness. After a failed update the tool stops application writers; do not assume it has automatically rolled back the database. A tested restore into a **fresh separate project** is the supported recovery procedure.

## Verification limits

Local Node unit tests and static syntax checks do not prove that the entire TypeScript workspace compiles or that PostgreSQL/Docker rehearsal passes. Production publication must remain gated on successful GitHub Actions and real service/provider checks. Validate deployment with actual provider test accounts and production-like data before admitting the pilot.
