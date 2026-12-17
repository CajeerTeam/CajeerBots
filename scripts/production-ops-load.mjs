#!/usr/bin/env node
// Intentionally bounded, real HTTP workload for an isolated staging deployment.
import { pathToFileURL } from 'node:url';
import { resolve } from 'node:path';
import { runLoad } from './rehearsal-load.mjs';

export function validateTarget(raw) {
  const url = new URL(raw);
  if (!['http:', 'https:'].includes(url.protocol) || url.username || url.password || url.search || url.hash || url.pathname !== '/api/health') {
    throw new Error('Target must be a plain /api/health HTTP(S) URL without credentials or query');
  }
  if (!['localhost', '127.0.0.1', '[::1]'].includes(url.hostname)) throw new Error('Load test must run against loopback; use an SSH tunnel for staging');
  return url.href;
}
export async function runOperationsLoad({ url, count = 1000, concurrency = 8, maxP95Ms = 1000, minRps = 10, fetcher = fetch }) {
  const target = validateTarget(url);
  return runLoad({ count, concurrency, maxP95Ms, minRps, operation: async () => {
    const response = await fetcher(target, { method: 'GET', cache: 'no-store', redirect: 'error', signal: AbortSignal.timeout(5000) });
    if (!response.ok) throw new Error(`Unexpected HTTP ${response.status}`);
    const payload = await response.json();
    if (!payload || payload.status === 'down' || payload.status === 'error') throw new Error('Health check not ready');
  } });
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const [url = 'http://127.0.0.1:3000/api/health', n = '1000', c = '8', p95 = '1000', rps = '10'] = process.argv.slice(2);
  runOperationsLoad({ url, count: Number(n), concurrency: Number(c), maxP95Ms: Number(p95), minRps: Number(rps) })
    .then((report) => { console.log(JSON.stringify(report, null, 2)); if (!report.passed) process.exitCode = 1; })
    .catch((error) => { console.error(error.message); process.exitCode = 1; });
}
