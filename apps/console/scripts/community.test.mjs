import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { createConsoleHandler } from '../server.mjs';
import { spawnSync } from 'node:child_process';
const built = spawnSync(process.execPath, ['scripts/build.mjs'], { cwd: new URL('../', import.meta.url), encoding: 'utf8' });
assert.equal(built.status, 0, built.stderr);

const admin = { id: 'admin-1', email: 'admin@example.org', scopes: ['*'], isActive: true };
const listen = server => new Promise(resolve => server.listen(0, '127.0.0.1', () => resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server => new Promise(resolve => server.close(resolve));
function remember(res, jar) { for (const header of res.headers.getSetCookie()) { const entry = header.split(';')[0]; const i = entry.indexOf('='); jar[entry.slice(0, i)] = entry.slice(i + 1); } }
const cookieHeader = jar => Object.entries(jar).map(([key, val]) => `${key}=${val}`).join('; ');

// Exercising real console HTTP/CSRF/session/proxy logic, with an isolated fake API;
// real PostgreSQL transactions have a separate Vitest E2E suite.
test('Community Management: create/edit/select resources, 409 conflicts, RBAC and CSRF', async t => {
  const received = [];
  const communities = new Map([['com-1', { id: 'com-1', slug: 'first', title: 'First', language: 'ru' }]]);
  let scoped = false;
  const upstream = createServer(async (req, res) => {
    const chunks = []; for await (const chunk of req) chunks.push(chunk);
    const body = chunks.length ? JSON.parse(Buffer.concat(chunks).toString()) : null;
    received.push({ url: req.url, method: req.method, authorization: req.headers.authorization, body });
    const send = (status, data) => { res.writeHead(status, { 'content-type': 'application/json' }); res.end(JSON.stringify(data)); };
    if (req.url === '/api/auth/login') return send(200, { account: admin, accessToken: 'access-10', refreshToken: 'refresh-10', accessTokenExpiresAt: new Date(Date.now() + 3600000).toISOString(), refreshTokenExpiresAt: new Date(Date.now() + 86400000).toISOString() });
    if (req.headers.authorization !== 'Bearer access-10') return send(401, { message: 'Not authenticated' });
    if (req.url === '/api/auth/me') return send(200, { account: admin, principal: { id: admin.id, type: 'user', scopes: scoped ? ['community:com-1', 'communities:read', 'communities:write'] : ['*'] } });
    if (req.url === '/api/communities' && req.method === 'GET') return send(200, [...communities.values()].filter(c => !scoped || c.id === 'com-1'));
    if (req.url === '/api/communities' && req.method === 'POST') {
      if (scoped) return send(403, { message: 'Community grant required' });
      if ([...communities.values()].some(c => c.slug === body.slug)) return send(409, { message: 'Slug already exists' });
      const created = { ...body, id: 'com-2' }; communities.set(created.id, created); return send(201, created);
    }
    const match = /^\/api\/communities\/([A-Za-z0-9_-]+)(?:\/(users|settings|bot-accounts))?$/.exec(req.url ?? '');
    if (!match) return send(404, { message: 'Unknown path' });
    const [, id, resource] = match;
    if (!communities.has(id)) return send(404, { message: 'Missing community' });
    if (scoped && id !== 'com-1') return send(403, { message: 'Community access denied' });
    if (req.method === 'GET') {
      if (resource === 'users') return send(200, [{ displayName: 'Member', provider: 'vk', id: 'user-1' }]);
      if (resource === 'settings') return send(200, [{ key: 'secret.setting', value: 'server-internal-do-not-render' }]);
      if (resource === 'bot-accounts') return send(200, [{ provider: 'telegram', username: 'testbot', isActive: true }]);
      if (!resource) return send(200, communities.get(id));
    }
    if (req.method === 'PATCH' && !resource) {
      if ([...communities.values()].some(c => c.id !== id && c.slug === body.slug)) return send(409, { message: 'Slug already exists' });
      const updated = { ...communities.get(id), ...body }; communities.set(id, updated); return send(200, updated);
    }
    return send(404, { message: 'Not found' });
  });
  const apiUrl = await listen(upstream); t.after(() => close(upstream));
  const consoleServer = createServer();
  const origin = await listen(consoleServer); t.after(() => close(consoleServer));
  consoleServer.on('request', createConsoleHandler({ CONSOLE_PUBLIC_ORIGIN: origin, CONSOLE_API_URL: apiUrl, CONSOLE_ALLOW_INSECURE_COOKIES: 'true' }));
  const request = (path, init = {}) => fetch(origin + path, { redirect: 'manual', ...init });
  const jar = {};
  let res = await request('/console/api/session/login', { method: 'POST', headers: { origin, 'content-type': 'application/json' }, body: JSON.stringify({ email: admin.email, password: 'valid-password' }) });
  assert.equal(res.status, 200); remember(res, jar);
  res = await request('/console/api/session', { headers: { cookie: cookieHeader(jar) } });
  assert.equal(res.status, 200); const csrf = (await res.json()).csrfToken;
  const action = (path, method, data, headers = {}) => request(`/console/api/communities/${path}`, { method, headers: { origin, cookie: cookieHeader(jar), 'content-type': 'application/json', 'x-csrf-token': csrf, ...headers }, body: JSON.stringify(data) });
  res = await request('/console/communities'); assert.equal(res.status, 200);
  for (const route of ['/console/api/data/communities', '/console/api/data/communities/com-1', '/console/api/data/communities/com-1/users', '/console/api/data/communities/com-1/settings', '/console/api/data/communities/com-1/bot-accounts']) {
    res = await request(route, { headers: { cookie: cookieHeader(jar) } }); assert.equal(res.status, 200, route);
  }
  res = await request('/console/api/data/communities/com-1/settings', { headers: { cookie: cookieHeader(jar) } });
  const filteredSettings = await res.json();
  assert.deepEqual(filteredSettings, [{ key: 'secret.setting' }]);
  assert(!JSON.stringify(filteredSettings).includes('server-internal-do-not-render'));
  res = await action('', 'POST', { slug: 'second', title: 'Second team', language: 'en' }); assert.equal(res.status, 201); assert.equal((await res.json()).id, 'com-2');
  res = await action('com-2', 'PATCH', { slug: 'updated-slug', title: 'Renamed Team', language: 'ru' }); assert.equal(res.status, 200);
  res = await request('/console/api/data/communities/com-2', { headers: { cookie: cookieHeader(jar) } }); assert.equal((await res.json()).slug, 'updated-slug');
  res = await action('com-2', 'PATCH', { slug: 'first' }); assert.equal(res.status, 409);
  res = await action('', 'POST', { slug: 'updated-slug', title: 'Second team' }); assert.equal(res.status, 409);
  // Do not allow arbitrary data, path traversal, unsafe slug or bypassing CSRF.
  for (const [path, method, payload] of [['', 'POST', { slug: '../evil', title: 'Bad' }], ['', 'POST', { slug: 'valid-name', title: 'Valid', isOwner: true }], ['com-1', 'PATCH', {}], ['com-1', 'PATCH', { language: 'a'.repeat(14) }]]) {
    res = await action(path, method, payload); assert.equal(res.status, 400);
  }
  res = await action('com-1', 'PATCH', { title: 'Attack' }, { origin: 'https://evil.example' }); assert.equal(res.status, 403);
  res = await action('com-1', 'PATCH', { title: 'Attack' }, { 'x-csrf-token': 'wrong' }); assert.equal(res.status, 403);
  res = await action('../secrets', 'PATCH', { title: 'Attack' }); assert.equal(res.status, 404);
  res = await request('/console/api/data/communities/com-1/../secrets', { headers: { cookie: cookieHeader(jar) } }); assert.equal(res.status, 404);
  scoped = true;
  res = await action('', 'POST', { slug: 'scoped-team', title: 'Scoped' }); assert.equal(res.status, 403);
  res = await action('com-2', 'PATCH', { title: 'Unauthorized' }); assert.equal(res.status, 403);
  res = await action('com-1', 'PATCH', { title: 'Allowed scoped edit' }); assert.equal(res.status, 200);
  assert(received.filter(r => ['POST','PATCH'].includes(r.method) && r.url.startsWith('/api/communities')).every(r => r.authorization === 'Bearer access-10'));
  assert(!received.some(r => r.url === '/api/secrets' || r.url?.startsWith('/api/secrets/')));
});
