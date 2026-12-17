#!/usr/bin/env node
// Runs inside the API container of an isolated production Compose installation.
// Exercises REAL PostgreSQL-backed auth, Console cookies/CSRF/RBAC and community
// transactions; deliberately never prints credentials or authentication tokens.
import assert from 'node:assert/strict';
import { randomBytes, randomUUID } from 'node:crypto';

export async function verifyLiveConsole({
  api = 'http://127.0.0.1:3000',
  consoleUrl = 'http://console:4173',
  publicOrigin = process.env.APP_PUBLIC_URL,
  adminToken = process.env.CAJEER_ADMIN_TOKEN,
  id = randomUUID().replaceAll('-', '').slice(0,16),
  password = randomBytes(32).toString('base64url'),
  request = fetch,
} = {}) {
  assert(/^https:\/\/[^/]+\/?$/.test(publicOrigin ?? ''), 'Rehearsal needs a HTTPS public origin');
  assert(adminToken && adminToken.length > 12, 'Bootstrap token missing');
  assert(/^[a-z0-9]{8,32}$/.test(id), 'Invalid isolated test ID');
  const email = `acceptance-${id}@example.invalid`;
  const slug = `acceptance-${id}`;
  async function call(url, method='GET', body, headers={}) {
    const response = await request(url, {
      method,
      redirect:'manual',
      signal:AbortSignal.timeout(15000),
      headers: { accept:'application/json', ...(body===undefined?{}:{'content-type':'application/json'}), ...headers },
      ...(body===undefined?{}:{body:JSON.stringify(body)}),
    });
    const text = await response.text();
    let data;
    try { data=JSON.parse(text); } catch { data=null; }
    return {status:response.status, data, text, headers:response.headers};
  }
  let r=await call(`${consoleUrl}/console/`);
  assert.equal(r.status,200,'Console must serve its actual built UI');
  assert.match(r.text,/CajeerBots — Management Console/);
  assert.match(r.headers.get('content-security-policy') ?? '',/script-src 'self'/);
  r=await call(`${consoleUrl}/console/api/data/communities`);
  assert.equal(r.status,401,'Anonymous access must be denied');
  r=await call(`${consoleUrl}/console/api/data/secrets/test/value`);
  assert.equal(r.status,404,'Secret values cannot be requested from Console');
  r=await call(`${api}/api/auth/admin/bootstrap`,'POST',{adminToken,email,password,displayName:'Acceptance QA',scopes:['*']});
  assert([200,201].includes(r.status),`Bootstrap failed (HTTP ${r.status})`);
  r=await call(`${consoleUrl}/console/api/session/login`,'POST',{email,password},{origin:publicOrigin});
  assert.equal(r.status,200,'Login through real Console server failed');
  const cookies=r.headers.getSetCookie();
  assert.equal(cookies.length,2,'Access and refresh cookie expected');
  for(const entry of cookies) {
    assert.match(entry,/; HttpOnly;/i);assert.match(entry,/; Secure;/i);
    assert.match(entry,/; SameSite=Strict;/i);
  }
  const cookie = cookies.map(s=>s.split(';')[0]).join('; ');
  const csrf = r.data?.csrfToken;
  assert(typeof csrf==='string' && csrf.length>20);
  const headers={cookie};
  r=await call(`${consoleUrl}/console/api/session`,'GET',undefined,headers);
  assert.equal(r.status,200,'Authenticated session must work');
  assert.equal(r.data?.account?.email,email);
  r=await call(`${consoleUrl}/console/api/communities/`,'POST',{slug,title:'Acceptance QA'}, {...headers,origin:publicOrigin});
  assert.equal(r.status,403,'Missing CSRF must reject writes');
  r=await call(`${consoleUrl}/console/api/communities/`,'POST',{slug,title:'Acceptance QA'}, {...headers,origin:'https://attacker.example', 'x-csrf-token':csrf});
  assert.equal(r.status,403,'Cross-origin write must be rejected');
  r=await call(`${consoleUrl}/console/api/communities/`,'POST',{slug,title:'Acceptance QA',language:'ru'}, {...headers,origin:publicOrigin,'x-csrf-token':csrf});
  assert([200,201].includes(r.status),`Real community create failed (HTTP ${r.status})`);
  const communityId=r.data?.id;assert(typeof communityId==='string' && communityId.length>0);
  r=await call(`${consoleUrl}/console/api/data/communities`,'GET',undefined,headers);
  assert.equal(r.status,200);assert(Array.isArray(r.data));
  assert(r.data.some(c=>c.id===communityId && c.slug===slug),'Created community missing from PostgreSQL-backed list');
  r=await call(`${consoleUrl}/console/api/data/communities/${communityId}`,'GET',undefined,headers);
  assert.equal(r.status,200);assert.equal(r.data.slug,slug);
  r=await call(`${consoleUrl}/console/api/data/communities/${communityId}/bot-accounts`,'GET',undefined,headers);
  assert.equal(r.status,200);assert(Array.isArray(r.data));
  r=await call(`${consoleUrl}/console/api/data/audit`,'GET',undefined,headers);
  assert.equal(r.status,200);assert(Array.isArray(r.data));
  assert(r.data.some(e=>e.resourceId===communityId || (e.resource==='community' && e.action?.includes('create'))),'Missing audited community creation');
  r=await call(`${consoleUrl}/console/api/session/logout`,'POST',{}, {...headers,origin:publicOrigin,'x-csrf-token':csrf});
  assert.equal(r.status,204,'Session revocation failed');
  r=await call(`${consoleUrl}/console/api/session`,'GET',undefined,headers);
  assert.equal(r.status,401,'Revoked session remains valid');
  return {passed:true,communityCreated:true,auditVerified:true,csrfVerified:true,sessionRevoked:true};
}

if (process.argv[1]?.endsWith('/console-live-acceptance.mjs')) {
  try {
    assert.equal(process.env.CAJEER_REHEARSAL_ISOLATED,'1','Only an isolated disposable environment is allowed');
    console.log(JSON.stringify(await verifyLiveConsole()));
  } catch(error) {
    console.error(`Console live acceptance failed: ${error.message}`);
    process.exitCode=1;
  }
}
