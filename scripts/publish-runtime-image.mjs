#!/usr/bin/env node
// Push the exact verified, tested Docker image; never build a replacement during publish.
import { spawnSync } from 'node:child_process';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { inspectBundle } from './publish-verified.mjs';
import { stableVersion } from './stable-evidence.mjs';

function run(args, {missingAllowed = false} = {}) {
  const result = spawnSync('docker', args, { encoding:'utf8', timeout:10 * 60 * 1000, maxBuffer:1024 * 1024 });
  if (result.error) throw result.error;
  if (result.status !== 0) {
    const error = result.stderr?.trim() || String(result.status);
    if (missingAllowed && /manifest unknown|manifest not found|no such manifest|not found: manifest unknown/i.test(error)) return null;
    throw new Error(`docker ${args[0]} failed: ${error}`);
  }
  return result.stdout.trim();
}
export async function publishRuntimeImage({bundle, publicKey, repo, commit, docker = run}) {
  if (!/^[A-Za-z0-9_.-]+\/[A-Za-z0-9_.-]+$/.test(repo ?? '')) throw new Error('Invalid registry repository');
  const { manifest, imageId, prefix } = await inspectBundle(bundle, publicKey);
  if (manifest.commit !== commit) throw new Error('Wrong source commit');
  const sourceTag = `cajeerbots:${stableVersion}`;
  const destination = `ghcr.io/${repo.toLowerCase()}:${stableVersion}`;
  // Registry checks happen after trusted signature, evidence and image archive verification.
  await docker(['load','--input',join(bundle,`${prefix}.image.tar.gz`)]);
  const id = await docker(['image','inspect','--format','{{.Id}}',sourceTag]);
  if (id !== imageId) throw new Error('Loaded image differs from rehearsed image');
  const revision = await docker(['image','inspect','--format','{{index .Config.Labels "org.opencontainers.image.revision"}}',sourceTag]);
  if (revision !== commit) throw new Error('Loaded image has wrong source revision');
  const prior = await docker(['manifest','inspect',destination], { missingAllowed: true });
  if (prior !== null) {
    await docker(['pull',destination]);
    if ((await docker(['image','inspect','--format','{{.Id}}',destination])) !== imageId)
      throw new Error('Registry version tag already references another image');
  } else {
    await docker(['tag',sourceTag,destination]);
    await docker(['push',destination]);
    await docker(['pull',destination]);
    if ((await docker(['image','inspect','--format','{{.Id}}',destination])) !== imageId)
      throw new Error('Registry image differs from tested image after push');
  }
  const digests = (await docker(['image','inspect','--format','{{json .RepoDigests}}',destination]));
  const digest = JSON.parse(digests).find(value => value.startsWith(`ghcr.io/${repo.toLowerCase()}@sha256:`));
  if (!digest) throw new Error('Registry did not return a content-addressed image digest');
  return { image: destination, digest, imageId };
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const [bundle, publicKey] = process.argv.slice(2);
  if (!bundle || !publicKey) throw new Error('Usage: publish-runtime-image.mjs BUNDLE_DIR TRUSTED_PUBLIC_KEY.pem');
  if (process.env.GITHUB_REF !== 'refs/heads/main' || process.env.GITHUB_EVENT_NAME !== 'workflow_dispatch') throw new Error('Registry publication requires explicit dispatch from main');
  console.log(JSON.stringify(await publishRuntimeImage({bundle,publicKey,repo:process.env.GITHUB_REPOSITORY,commit:process.env.GITHUB_SHA})));
}
