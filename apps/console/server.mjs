import { createServer } from 'node:http';
import { readFile, stat } from 'node:fs/promises';
import { createHmac, timingSafeEqual } from 'node:crypto';
import { resolve, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

const ROOT = dirname(fileURLToPath(import.meta.url));
const ASSETS = resolve(ROOT, 'dist');
const MAX_BODY_BYTES = 8192;
const MAX_UPSTREAM_BYTES = 262144;
const ACCESS_COOKIE = 'cajeer_console_access';
const REFRESH_COOKIE = 'cajeer_console_refresh';
const TYPES = { '.js': 'text/javascript; charset=utf-8', '.css': 'text/css; charset=utf-8', '.html': 'text/html; charset=utf-8', '.svg': 'image/svg+xml' };

function settings(env) {
  const publicOrigin = new URL(env.CONSOLE_PUBLIC_ORIGIN ?? '');
  if (!['http:', 'https:'].includes(publicOrigin.protocol) || publicOrigin.pathname !== '/' || publicOrigin.search || publicOrigin.hash || publicOrigin.username || publicOrigin.password) {
    throw new Error('CONSOLE_PUBLIC_ORIGIN must be an origin without path or credentials');
  }
  const insecure = publicOrigin.protocol === 'http:';
  if (insecure && !(env.CONSOLE_ALLOW_INSECURE_COOKIES === 'true' && ['localhost', '127.0.0.1', '[::1]'].includes(publicOrigin.hostname))) {
    throw new Error('Console cookies require HTTPS; only loopback development may opt in to HTTP');
  }
  const api = new URL(env.CONSOLE_API_URL ?? 'http://127.0.0.1:3000');
  if (!['http:', 'https:'].includes(api.protocol) || api.pathname !== '/' || api.search || api.username || api.password) throw new Error('Invalid CONSOLE_API_URL');
  return { origin: publicOrigin.origin, api: api.origin, secure: !insecure };
}

function cookies(req) {
  const result = Object.create(null);
  for (const piece of String(req.headers.cookie ?? '').split(';')) {
    const pos = piece.indexOf('=');
    if (pos < 1) continue;
    try { result[piece.slice(0, pos).trim()] = decodeURIComponent(piece.slice(pos + 1).trim()); } catch { /* malformed cookie ignored */ }
  }
  return result;
}
function cookie(name, value, secure, maxAge) {
  return `${name}=${encodeURIComponent(value)}; Path=/console/; HttpOnly; SameSite=Strict; ${secure ? 'Secure; ' : ''}Max-Age=${maxAge}`;
}
function cookieAge(date, fallback) {
  const timestamp = Date.parse(date ?? '');
  return Number.isFinite(timestamp) ? Math.max(0, Math.min(fallback, Math.ceil((timestamp - Date.now()) / 1000))) : fallback;
}
function csrfFor(refresh) { return createHmac('sha256', refresh).update('cajeerbots-console:csrf:v1').digest('base64url'); }
function csrfOk(request, jar) {
  const supplied = request.headers['x-csrf-token'];
  if (typeof supplied !== 'string' || !jar[REFRESH_COOKIE] || supplied.length > 200) return false;
  const actual = Buffer.from(supplied);
  const expected = Buffer.from(csrfFor(jar[REFRESH_COOKIE]));
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}
function attachSession(response, payload, secure) {
  response.setHeader('Set-Cookie', [
    cookie(ACCESS_COOKIE, payload.accessToken, secure, cookieAge(payload.accessTokenExpiresAt, 3600)),
    cookie(REFRESH_COOKIE, payload.refreshToken, secure, cookieAge(payload.refreshTokenExpiresAt, 60 * 60 * 24 * 30)),
  ]);
}
function clearSession(response, secure) {
  response.setHeader('Set-Cookie', [cookie(ACCESS_COOKIE, '', secure, 0), cookie(REFRESH_COOKIE, '', secure, 0)]);
}
function send(response, status, data, extra = {}) {
  const body = JSON.stringify(data);
  response.writeHead(status, { 'content-type': 'application/json; charset=utf-8', 'cache-control': 'no-store', ...extra });
  response.end(body);
}
function fail(response, code, message) { send(response, code, { error: message }); }
async function readJson(request) {
  if (!String(request.headers['content-type'] ?? '').toLowerCase().startsWith('application/json')) {
    const error = new Error('Content-Type must be application/json'); error.status = 415; throw error;
  }
  let body = '';
  for await (const chunk of request) {
    body += chunk.toString('utf8');
    if (Buffer.byteLength(body) > MAX_BODY_BYTES) { const error = new Error('Request too large'); error.status = 413; throw error; }
  }
  try { return JSON.parse(body); } catch { const error = new Error('Invalid JSON'); error.status = 400; throw error; }
}
async function requestApi(api, route, method = 'GET', body, token, timeoutMs = 8000) {
  const url = new URL(route, api);
  const response = await fetch(url, {
    method, redirect: 'manual', signal: AbortSignal.timeout(timeoutMs),
    headers: { accept: 'application/json', ...(body === undefined ? {} : { 'content-type': 'application/json' }), ...(token ? { authorization: `Bearer ${token}` } : {}) },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  if ([301, 302, 303, 307, 308].includes(response.status)) throw new Error('Upstream redirects are forbidden');
  const length = Number(response.headers.get('content-length'));
  if (length > MAX_UPSTREAM_BYTES) throw new Error('Upstream response too large');
  let size = 0; const chunks = [];
  for await (const chunk of response.body) {
    size += chunk.byteLength;
    if (size > MAX_UPSTREAM_BYTES) { throw new Error('Upstream response too large'); }
    chunks.push(Buffer.from(chunk));
  }
  const raw = Buffer.concat(chunks).toString('utf8');
  let data;
  try { data = JSON.parse(raw); } catch { throw new Error('Invalid upstream JSON'); }
  return { status: response.status, data };
}
async function authenticated(config, response, jar, path) {
  if (!jar[REFRESH_COOKIE]) return null;
  if (jar[ACCESS_COOKIE]) {
    const result = await requestApi(config.api, path, 'GET', undefined, jar[ACCESS_COOKIE]);
    if (result.status !== 401) return { ...result, csrfToken: csrfFor(jar[REFRESH_COOKIE]), accessToken: jar[ACCESS_COOKIE] };
  }
  const rotated = await requestApi(config.api, '/api/auth/refresh', 'POST', { refreshToken: jar[REFRESH_COOKIE] });
  if (![200, 201].includes(rotated.status) || !rotated.data?.accessToken || !rotated.data?.refreshToken) {
    clearSession(response, config.secure);
    return null;
  }
  attachSession(response, rotated.data, config.secure);
  const result = await requestApi(config.api, path, 'GET', undefined, rotated.data.accessToken);
  return { ...result, csrfToken: csrfFor(rotated.data.refreshToken), accessToken: rotated.data.accessToken };
}
function permittedDataRoute(path) {
  if (path === '/communities') return '/api/communities';
  const community = /^\/communities\/([A-Za-z0-9_-]{1,80})$/.exec(path);
  if (community) return `/api/communities/${community[1]}`;
  const members = /^\/communities\/([A-Za-z0-9_-]{1,80})\/(users|roles|settings)$/.exec(path);
  if (members) return `/api/communities/${members[1]}/${members[2]}`;
  const permissions = /^\/communities\/([A-Za-z0-9_-]{1,80})\/roles\/permissions$/.exec(path);
  if (permissions) return `/api/communities/${permissions[1]}/roles/permissions`;
  if (path === '/health') return '/api/health';
  if (path === '/sessions') return '/api/auth/sessions';
  if (path === '/admin-accounts') return '/api/auth/admin-accounts';
  if (path === '/secrets') return '/api/secrets';
  if (path === '/ai/config') return '/api/ai/config';
  if (path === '/ai/usage') return '/api/ai/usage';
  if (path === '/observability/summary') return '/api/observability/summary';
  if (path === '/observability/incidents') return '/api/observability/incidents';
  if (path === '/observability/probes') return '/api/observability/probes';
  if (path === '/audit') return '/api/audit';
  if (path === '/system/diagnostics') return '/api/system/diagnostics';
  const setting = /^\/communities\/([A-Za-z0-9_-]{1,80})\/settings\/([A-Za-z0-9._:-]{2,160})(\/history)?$/.exec(path);
  if (setting) return `/api/communities/${setting[1]}/settings/${setting[2]}${setting[3] ?? ''}`;
  const secretHistory = /^\/secrets\/([A-Za-z0-9._:-]{2,160})\/history$/.exec(path);
  if (secretHistory) return `/api/secrets/${secretHistory[1]}/history`;
  if (path === '/system') return '/api/system/report';
  const match = /^\/communities\/([A-Za-z0-9_-]{1,80})\/bot-accounts$/.exec(path);
  if (match) return `/api/communities/${match[1]}/bot-accounts`;
  const runtime = /^\/communities\/([A-Za-z0-9_-]{1,80})\/bot-runtime\/status$/.exec(path);
  if (runtime) return `/api/communities/${runtime[1]}/bot-runtime/status`;
  const webhook = /^\/communities\/([A-Za-z0-9_-]{1,80})\/bot-runtime\/accounts\/([A-Za-z0-9_-]{1,80})\/webhook-url$/.exec(path);
  return webhook ? `/api/communities/${webhook[1]}/bot-runtime/accounts/${webhook[2]}/webhook-url` : null;
}
// A closed route table prevents the console from becoming an arbitrary authenticated API proxy.
function permittedBotMutation(path, method, body) {
  const base = /^\/([A-Za-z0-9_-]{1,80})\/([A-Za-z0-9_-]{1,80})(?:\/(credentials|enable|disable))?$/.exec(path);
  const connect = /^\/([A-Za-z0-9_-]{1,80})\/connect$/.exec(path);
  if (connect && method === 'POST' && exactFields(body, ['provider', 'mode', 'externalId', 'token'], ['provider', 'token']) &&
      ['telegram','vk','discord'].includes(body.provider) && ['polling','webhook'].includes(body.mode ?? 'polling') && validToken(body.token) &&
      (body.externalId === undefined || (typeof body.externalId === 'string' && body.externalId.length <= 120))) {
    return { route: `/api/communities/${connect[1]}/bot-accounts/connect`, method: 'POST', body };
  }
  if (!base) return null;
  const [, communityId, accountId, operation] = base;
  const route = `/api/communities/${communityId}/bot-accounts/${accountId}`;
  if (!operation && method === 'PATCH' && exactFields(body, ['mode', 'username'], []) && Object.keys(body).length > 0 &&
      (body.mode === undefined || ['polling','webhook'].includes(body.mode)) &&
      (body.username === undefined || (typeof body.username === 'string' && body.username.length <= 120))) {
    return { route, method: 'PATCH', body };
  }
  if (operation === 'credentials' && method === 'POST' && exactFields(body, ['token'], ['token']) && validToken(body.token)) {
    return { route: `${route}/credentials`, method: 'POST', body };
  }
  if (['enable','disable'].includes(operation) && method === 'POST' && exactFields(body, [], [])) {
    return { route: `${route}/${operation}`, method: 'POST' };
  }
  return null;
}
// The console is not a generic API proxy. Only the existing Community CRUD
// operations are reachable; backend ScopedAuthGuard remains authoritative.
function permittedCommunityMutation(path, method, body) {
  const create = path === '/' && method === 'POST';
  const update = /^\/([A-Za-z0-9_-]{1,80})$/.exec(path);
  if (!create && !(update && method === 'PATCH')) return null;
  if (!exactFields(body, ['slug', 'title', 'language'], create ? ['slug', 'title'] : [])) return null;
  if (!create && Object.keys(body).length === 0) return null;
  const validSlug = value => typeof value === 'string' && value.length >= 2 && value.length <= 64 && /^[a-z0-9][a-z0-9-]*[a-z0-9]$/.test(value);
  const validTitle = value => typeof value === 'string' && value.length >= 2 && value.length <= 120 && value.trim().length >= 2;
  const validLanguage = value => typeof value === 'string' && value.length >= 2 && value.length <= 12 && /^[a-zA-Z]{2}(?:-[a-zA-Z0-9]{2,8})?$/.test(value);
  if ((body.slug !== undefined && !validSlug(body.slug)) ||
      (body.title !== undefined && !validTitle(body.title)) ||
      (body.language !== undefined && !validLanguage(body.language))) return null;
  return { route: create ? '/api/communities' : `/api/communities/${update[1]}`, method, body };
}
// Only explicit account, community user and community role mutations are allowed.
// IDs and bodies are checked before any call to the upstream Auth/RBAC APIs.
function permittedIdentityMutation(path, method, body) {
  const admin = /^\/admin-accounts(?:\/([A-Za-z0-9_-]{1,80}))?$/.exec(path);
  if (admin) {
    if (!admin[1] && method === 'POST' && exactFields(body, ['email','password','displayName','scopes'], ['email','password','scopes']) &&
      typeof body.email === 'string' && /^[^\s@]+@[^\s@]+\.[^\s@]+$/.test(body.email) && body.email.length <= 320 &&
      typeof body.password === 'string' && body.password.length >= 10 && body.password.length <= 512 &&
      validDisplayName(body.displayName) && validScopes(body.scopes))
      return { route: '/api/auth/admin-accounts', method, body };
    if (admin[1] && method === 'PATCH' && exactFields(body, ['displayName','scopes','isActive'], []) && Object.keys(body).length &&
      validDisplayName(body.displayName, true) && (body.scopes === undefined || validScopes(body.scopes)) &&
      (body.isActive === undefined || typeof body.isActive === 'boolean'))
      return { route: `/api/auth/admin-accounts/${admin[1]}`, method, body };
    return null;
  }
  const users = /^\/communities\/([A-Za-z0-9_-]{1,80})\/users(?:\/([A-Za-z0-9_-]{1,80})(?:\/roles(?:\/([A-Za-z0-9_-]{1,80}))?)?)?$/.exec(path);
  if (users) {
    const [, c, user, role] = users;
    const root = `/api/communities/${c}/users`;
    if (!user && method === 'POST' && exactFields(body, ['provider','externalId','username','displayName','locale'], ['provider','externalId']) &&
      ['telegram','vk','discord'].includes(body.provider) && stringField(body.externalId,1,120) && stringField(body.username,0,120,true) && (body.displayName === undefined || stringField(body.displayName,0,160)) && stringField(body.locale,2,12,true))
      return { route: root, method, body };
    if (user && !role && !path.endsWith('/roles') && method === 'PATCH' && exactFields(body, ['username','displayName','locale'], []) && Object.keys(body).length &&
      stringField(body.username,0,120,true) && (body.displayName === undefined || stringField(body.displayName,0,160)) && stringField(body.locale,2,12,true))
      return { route: `${root}/${user}`, method, body };
    if (user && path.endsWith('/roles') && method === 'POST' && exactFields(body, ['roleId'], ['roleId']) && stringField(body.roleId,1,80))
      return { route: `${root}/${user}/roles`, method, body };
    if (user && role && method === 'DELETE' && exactFields(body, [], []))
      return { route: `${root}/${user}/roles/${role}`, method };
    return null;
  }
  const roles = /^\/communities\/([A-Za-z0-9_-]{1,80})\/roles(?:\/([A-Za-z0-9_-]{1,80})\/permissions)?$/.exec(path);
  if (roles) {
    const [, c, role] = roles;
    if (!role && method === 'POST' && exactFields(body, ['code','title','priority','scopes'], ['code','title','scopes']) &&
      typeof body.code === 'string' && /^[a-z0-9][a-z0-9:_-]{1,79}$/.test(body.code) &&
      stringField(body.title,2,120) && (body.priority === undefined || (Number.isInteger(body.priority) && body.priority >= 0 && body.priority <= 10000)) && validScopes(body.scopes, true))
      return { route: `/api/communities/${c}/roles`, method, body };
    if (role && method === 'PUT' && exactFields(body,['scopes'],['scopes']) && validScopes(body.scopes,true))
      return { route: `/api/communities/${c}/roles/${role}/permissions`, method, body };
  }
  return null;
}
function validDisplayName(value, nullable = false) { return value === undefined || (nullable && value === null) || stringField(value, 1, 120); }
function stringField(value, min, max, optional = false) { return (optional && value === undefined) || (typeof value === 'string' && value.length >= min && value.length <= max); }
function validScopes(value, mayEmpty = false) {
  return Array.isArray(value) && value.length <= 256 && (mayEmpty || value.length > 0) &&
    value.every(scope => typeof scope === 'string' && scope.length > 0 && scope.length <= 120 && scope === scope.trim());
}
function validToken(value) { return typeof value === 'string' && value.length >= 8 && value.length <= 2048 && !/[\s\x00-\x1f\x7f]/.test(value); }
function exactFields(body, fields, required) {
  return body !== null && typeof body === 'object' && !Array.isArray(body) &&
    Object.keys(body).every(key => fields.includes(key)) && required.every(key => Object.hasOwn(body, key));
}

// Closed write allowlist: each operation is mapped to a specific existing API endpoint.
// A setting may be JSON but cannot be used to upload an unbounded payload.
function permittedOperationsMutation(path, method, body) {
  const setting = /^\/communities\/([A-Za-z0-9_-]{1,80})\/settings\/([A-Za-z0-9._:-]{2,160})$/.exec(path);
  if (setting && method === 'PUT' && exactFields(body, ['value', 'reason'], ['value']) &&
      (body.reason === undefined || stringField(body.reason, 0, 400)) &&
      body.value !== undefined && serializedJsonFits(body.value, 6500)) {
    return { route: `/api/communities/${setting[1]}/settings/${setting[2]}`, method, body };
  }
  const secret = /^\/secrets(?:\/([A-Za-z0-9._:-]{2,160})\/rotate)?$/.exec(path);
  if (secret && method === 'POST' && exactFields(body, secret[1] ? ['value','description','reason'] : ['key','value','description','reason'], ['value', ...(secret[1] ? [] : ['key'])]) &&
      (secret[1] || (typeof body.key === 'string' && /^[a-zA-Z0-9._:-]{2,160}$/.test(body.key))) &&
      typeof body.value === 'string' && body.value.length >= 1 && body.value.length <= 4096 &&
      (body.description === undefined || stringField(body.description, 0, 500)) &&
      (body.reason === undefined || stringField(body.reason, 0, 500))) {
    return { route: secret[1] ? `/api/secrets/${secret[1]}/rotate` : '/api/secrets', method, body };
  }
  if (path === '/observability/collect' && method === 'POST' && exactFields(body, [], [])) {
    return { route: '/api/observability/collect', method, body: {includeDiagnostics:true, evaluateAlerts:true, runProbes:true} };
  }
  const probe = /^\/observability\/probes\/([A-Za-z0-9._-]{1,120})\/run$/.exec(path);
  if (probe && method === 'POST' && exactFields(body, [], [])) {
    return { route: `/api/observability/probes/${probe[1]}/run`, method, body: {} };
  }
  return null;
}
// Closed, strictly validated AI operations; never accept an arbitrary upstream path.
function permittedAiMutation(path, method, body) {
  if (path === '/config' && method === 'PUT' && exactFields(body, ['model'], ['model']) &&
      typeof body.model === 'string' && /^[A-Za-z0-9][A-Za-z0-9._-]{1,100}$/.test(body.model)) {
    return { route: '/api/ai/config', method, body };
  }
  if (path === '/test' && method === 'POST' && exactFields(body, [], [])) {
    return { route: '/api/ai/test', method, body: {} };
  }
  if (path === '/responses' && method === 'POST' && exactFields(body, ['input','model','maxOutputTokens'], ['input']) &&
      typeof body.input === 'string' && body.input.trim().length > 0 && body.input.length <= 8000 &&
      (body.model === undefined || (typeof body.model === 'string' && /^[A-Za-z0-9][A-Za-z0-9._-]{1,100}$/.test(body.model))) &&
      (body.maxOutputTokens === undefined || (Number.isInteger(body.maxOutputTokens) && body.maxOutputTokens >= 16 && body.maxOutputTokens <= 2048))) {
    return { route: '/api/ai/responses', method, body };
  }
  return null;
}

function serializedJsonFits(value, size) {
  try { const json = JSON.stringify(value); return json !== undefined && Buffer.byteLength(json) <= size; }
  catch { return false; }
}

const allowedPages = new Set(['/console/', '/console/login', '/console/overview', '/console/communities', '/console/bots', '/console/users', '/console/roles', '/console/admins', '/console/sessions', '/console/profile', '/console/settings', '/console/secrets', '/console/diagnostics', '/console/ai']);
const allowedAssets = new Set(['/console/app.js', '/console/explorer.js', '/console/styles.css']);
async function serveStatic(response, pathname) {
  const asset = allowedPages.has(pathname) ? 'index.html' : allowedAssets.has(pathname) ? pathname.split('/').pop() : null;
  if (!asset) return fail(response, 404, 'Not found');
  const path = resolve(ASSETS, asset);
  try {
    const info = await stat(path);
    if (!info.isFile() || info.size > 2 * 1024 * 1024) return fail(response, 404, 'Not found');
    const bytes = await readFile(path);
    const suffix = asset.slice(asset.lastIndexOf('.'));
    response.writeHead(200, { 'content-type': TYPES[suffix] ?? 'application/octet-stream', 'cache-control': asset === 'index.html' ? 'no-store' : 'no-cache', 'content-length': bytes.length });
    response.end(bytes);
  } catch { fail(response, 404, 'Console assets missing: run pnpm --filter @cajeerbots/console build'); }
}
export function createConsoleHandler(env = process.env) {
  const config = settings(env);
  return async (request, response) => {
    response.setHeader('X-Content-Type-Options', 'nosniff');
    response.setHeader('Referrer-Policy', 'no-referrer');
    response.setHeader('X-Frame-Options', 'DENY');
    response.setHeader('Cross-Origin-Opener-Policy', 'same-origin');
    response.setHeader('Content-Security-Policy', "default-src 'none'; script-src 'self'; style-src 'self'; connect-src 'self'; img-src 'self' data:; font-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'");
    let url;
    try { url = new URL(request.url, config.origin); } catch { return fail(response, 400, 'Bad URL'); }
    if (request.url?.startsWith('//') || url.origin !== config.origin) return fail(response, 400, 'Invalid request URL');
    const pathname = url.pathname;
    if (pathname === '/') { response.writeHead(302, { location: '/console/', 'cache-control': 'no-store' }); response.end(); return; }
    if (!pathname.startsWith('/console/')) return fail(response, 404, 'Not found');
    if (pathname === '/console/health') {
      if (request.method !== 'GET') return fail(response, 405, 'Method not allowed');
      try {
        // A missing compiled frontend or unreachable backend is NOT a ready Console.
        for (const asset of ['index.html', 'app.js', 'explorer.js', 'styles.css']) {
          const info = await stat(resolve(ASSETS, asset));
          if (!info.isFile() || info.size === 0 || info.size > 2 * 1024 * 1024) throw Error('Invalid compiled Console asset');
        }
        const backend = await requestApi(config.api, '/api/health', 'GET', undefined, undefined, 2500);
        if (backend.status !== 200 || backend.data?.status !== 'ok') throw Error('API is not ready');
        return send(response, 200, { status: 'ok' });
      } catch {
        return send(response, 503, { status: 'unavailable' });
      }
    }

    if (request.method !== 'GET' && request.method !== 'HEAD' && request.method !== 'POST' && request.method !== 'PATCH' && request.method !== 'PUT' && request.method !== 'DELETE') return fail(response, 405, 'Method not allowed');
    if (!pathname.startsWith('/console/api/')) {
      if (request.method !== 'GET' && request.method !== 'HEAD') return fail(response, 405, 'Method not allowed');
      return serveStatic(response, pathname);
    }
    if (request.method === 'HEAD') return fail(response, 405, 'Method not allowed');
    const jar = cookies(request);
    try {
      if (['POST', 'PATCH', 'PUT', 'DELETE'].includes(request.method)) {
        if (request.headers.origin !== config.origin || request.headers['sec-fetch-site'] === 'cross-site') return fail(response, 403, 'Origin denied');
      }
      if (pathname === '/console/api/session/login' && request.method === 'POST') {
        const body = await readJson(request);
        if (!body || typeof body !== 'object' || !/^\S+@\S+\.\S+$/.test(body.email ?? '') || typeof body.password !== 'string' || body.password.length > 512 || body.password.length === 0 || !['code','recoveryCode'].every(key => body[key] === undefined || (typeof body[key] === 'string' && body[key].length <= 32))) return fail(response, 400, 'Invalid credentials format');
        const result = await requestApi(config.api, '/api/auth/login', 'POST', { email: body.email, password: body.password, ...(body.code ? { code: body.code } : {}), ...(body.recoveryCode ? { recoveryCode: body.recoveryCode } : {}) });
        if (result.status !== 200 && result.status !== 201) return fail(response, result.status === 401 ? 401 : 400, result.status === 401 ? 'Incorrect credentials or second factor' : 'Login failed');
        if (!result.data?.accessToken || !result.data?.refreshToken || !result.data?.account) throw new Error('Incomplete authentication response');
        attachSession(response, result.data, config.secure);
        return send(response, 200, { account: result.data.account, csrfToken: csrfFor(result.data.refreshToken) });
      }
      if (pathname === '/console/api/session/logout' && request.method === 'POST') {
        if (!csrfOk(request, jar)) return fail(response, 403, 'CSRF denied');
        let revoked = false;
        try {
          const result = await requestApi(config.api, '/api/auth/logout', 'POST', { refreshToken: jar[REFRESH_COOKIE] });
          revoked = [200, 201, 204].includes(result.status);
        } catch { /* revoke failure: local cookies are cleared, but report remote uncertainty */ }
        clearSession(response, config.secure);
        if (!revoked) return fail(response, 502, 'Session cookie cleared; server-side revocation could not be confirmed');
        response.writeHead(204, { 'cache-control': 'no-store' }); response.end(); return;
      }
      if (pathname === '/console/api/session' && request.method === 'GET') {
        const result = await authenticated(config, response, jar, '/api/auth/me');
        if (!result) return fail(response, 401, 'Not authenticated');
        if (result.status !== 200) return fail(response, result.status === 403 ? 403 : 401, 'Authentication failed');
        return send(response, 200, { ...result.data, csrfToken: result.csrfToken });
      }
      if (pathname.startsWith('/console/api/ai/') && ['POST','PUT'].includes(request.method)) {
        if (!csrfOk(request, jar)) return fail(response, 403, 'CSRF denied');
        if (url.search) return fail(response, 404, 'Not found');
        const body = await readJson(request);
        const mutation = permittedAiMutation(pathname.slice('/console/api/ai'.length), request.method, body);
        if (!mutation) return fail(response, 400, 'Invalid AI operation');
        const auth = await authenticated(config, response, jar, '/api/auth/me');
        if (!auth) return fail(response, 401, 'Not authenticated');
        if (auth.status !== 200) return fail(response, auth.status === 403 ? 403 : 401, 'Authentication failed');
        const result = await requestApi(config.api, mutation.route, mutation.method, mutation.body, auth.accessToken, 55000);
        return send(response, result.status, result.data);
      }
      if (pathname.startsWith('/console/api/operations/') && ['POST','PUT'].includes(request.method)) {
        if (!csrfOk(request, jar)) return fail(response, 403, 'CSRF denied');
        if (url.search) return fail(response, 404, 'Not found');
        const body = await readJson(request);
        const mutation = permittedOperationsMutation(pathname.slice('/console/api/operations'.length), request.method, body);
        if (!mutation) return fail(response, 400, 'Invalid operations request');
        const auth = await authenticated(config, response, jar, '/api/auth/me');
        if (!auth) return fail(response, 401, 'Not authenticated');
        if (auth.status !== 200) return fail(response, auth.status === 403 ? 403 : 401, 'Authentication failed');
        const result = await requestApi(config.api, mutation.route, mutation.method, mutation.body, auth.accessToken, 20000);
        return send(response, result.status, result.data);
      }
      if (pathname.startsWith('/console/api/identity/') && ['POST','PATCH','PUT','DELETE'].includes(request.method)) {
        if (!csrfOk(request, jar)) return fail(response, 403, 'CSRF denied');
        if (url.search) return fail(response, 404, 'Not found');
        const body = request.method === 'DELETE' ? {} : await readJson(request);
        const mutation = permittedIdentityMutation(pathname.slice('/console/api/identity'.length), request.method, body);
        if (!mutation) return fail(response, 400, 'Invalid identity operation');
        const auth = await authenticated(config, response, jar, '/api/auth/me');
        if (!auth) return fail(response, 401, 'Not authenticated');
        if (auth.status !== 200) return fail(response, auth.status === 403 ? 403 : 401, 'Authentication failed');
        const result = await requestApi(config.api, mutation.route, mutation.method, mutation.body, auth.accessToken);
        return send(response, result.status, result.data);
      }
      if (pathname.startsWith('/console/api/sessions/') && request.method === 'POST') {
        if (!csrfOk(request, jar)) return fail(response, 403, 'CSRF denied');
        if (url.search) return fail(response, 404, 'Not found');
        const match = /^\/console\/api\/sessions\/([A-Za-z0-9_-]{1,80})\/revoke$/.exec(pathname);
        const body = await readJson(request);
        if (!match || !exactFields(body, [], [])) return fail(response, 400, 'Invalid session operation');
        const auth = await authenticated(config, response, jar, '/api/auth/me');
        if (!auth) return fail(response, 401, 'Not authenticated');
        if (auth.status !== 200) return fail(response, auth.status === 403 ? 403 : 401, 'Authentication failed');
        const result = await requestApi(config.api, `/api/auth/sessions/${match[1]}/revoke`, 'POST', {}, auth.accessToken);
        return send(response, result.status, result.data);
      }
      if (pathname.startsWith('/console/api/communities/') && ['POST', 'PATCH'].includes(request.method)) {
        if (!csrfOk(request, jar)) return fail(response, 403, 'CSRF denied');
        if (url.search) return fail(response, 404, 'Not found');
        const body = await readJson(request);
        const mutation = permittedCommunityMutation(pathname.slice('/console/api/communities'.length), request.method, body);
        if (!mutation) return fail(response, 400, 'Invalid community operation');
        const auth = await authenticated(config, response, jar, '/api/auth/me');
        if (!auth) return fail(response, 401, 'Not authenticated');
        if (auth.status !== 200) return fail(response, auth.status === 403 ? 403 : 401, 'Authentication failed');
        const result = await requestApi(config.api, mutation.route, mutation.method, mutation.body, auth.accessToken);
        return send(response, result.status, result.data);
      }
      if (pathname.startsWith('/console/api/bots/') && ['POST', 'PATCH'].includes(request.method)) {
        if (!csrfOk(request, jar)) return fail(response, 403, 'CSRF denied');
        if (url.search) return fail(response, 404, 'Not found');
        const body = await readJson(request);
        const mutation = permittedBotMutation(pathname.slice('/console/api/bots'.length), request.method, body);
        if (!mutation) return fail(response, 400, 'Invalid bot operation');
        const auth = await authenticated(config, response, jar, '/api/auth/me');
        if (!auth) return fail(response, 401, 'Not authenticated');
        if (auth.status !== 200) return fail(response, auth.status === 403 ? 403 : 401, 'Authentication failed');
        const result = await requestApi(config.api, mutation.route, mutation.method, mutation.body, auth.accessToken, 20000);
        return send(response, result.status, result.data);
      }
      if (request.method === 'GET' && pathname.startsWith('/console/api/data/')) {
        const route = permittedDataRoute(pathname.slice('/console/api/data'.length));
        if (!route || url.search) return fail(response, 404, 'Not found');
        const result = await authenticated(config, response, jar, route);
        if (!result) return fail(response, 401, 'Not authenticated');
        if (result.status >= 400) return send(response, result.status, result.data);
        // Community overview needs setting names, never serialized setting values.
        if (/^\/console\/api\/data\/communities\/[A-Za-z0-9_-]{1,80}\/settings$/.test(pathname)) {
          if (!Array.isArray(result.data)) throw new Error('Invalid settings response');
          return send(response, result.status, result.data.map(item => ({ key: item.key })));
        }
        if (/^\/console\/api\/data\/communities\/[A-Za-z0-9_-]{1,80}\/settings\/[A-Za-z0-9._:-]{2,160}\/history$/.test(pathname)) {
          if (!Array.isArray(result.data)) throw new Error('Invalid settings history');
          return send(response, 200, result.data.map(item => ({
            id: item.id, actorId: item.actorId, reason: item.reason, createdAt: item.createdAt,
          })));
        }
        if (pathname === '/console/api/data/secrets') {
          if (!Array.isArray(result.data)) throw new Error('Invalid secrets response');
          return send(response, 200, result.data.map(item => ({
            key: item.key, description: item.description, version: item.version,
            rotatedAt: item.rotatedAt, updatedAt: item.updatedAt,
          })));
        }
        if (pathname.startsWith('/console/api/data/secrets/') && pathname.endsWith('/history')) {
          if (!Array.isArray(result.data)) throw new Error('Invalid secret history');
          return send(response, 200, result.data.map(item => ({
            version: item.version, actorId: item.actorId, reason: item.reason, createdAt: item.createdAt,
          })));
        }
        if (pathname === '/console/api/data/audit') {
          if (!Array.isArray(result.data)) throw new Error('Invalid audit records');
          return send(response, 200, result.data.map(item => ({
            id: item.id, actorId: item.actorId, actorType: item.actorType,
            action: item.action, resource: item.resource, resourceId: item.resourceId,
            createdAt: item.createdAt,
          })));
        }
        return send(response, result.status, result.data);
      }
      return fail(response, 404, 'Not found');
    } catch (error) {
      if (error?.status) return fail(response, error.status, error.message);
      // Do not leak credentials, internal URLs, upstream responses, or stack traces to clients.
      console.error('[console] request failed:', error instanceof Error ? error.name : 'unknown');
      return fail(response, 502, 'Backend temporarily unavailable');
    }
  };
}
export function startConsole(env = process.env) {
  const server = createServer(createConsoleHandler(env));
  server.requestTimeout = 15000;
  server.headersTimeout = 10000;
  server.listen(Number(env.CONSOLE_PORT ?? '4173'), env.CONSOLE_HOST ?? '127.0.0.1');
  const shutdown = () => server.close(() => process.exit(0));
  process.once('SIGINT', shutdown); process.once('SIGTERM', shutdown);
  return server;
}
if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) startConsole();
