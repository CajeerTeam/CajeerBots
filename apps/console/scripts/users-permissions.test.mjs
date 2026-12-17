import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawnSync } from 'node:child_process';
import { createConsoleHandler } from '../server.mjs';
import { canDelegateAdminScopes } from '../../../packages/security/src/delegation-policy.ts';

const build = spawnSync(process.execPath, ['scripts/build.mjs'], { cwd: new URL('../', import.meta.url), encoding: 'utf8' });
assert.equal(build.status, 0, build.stderr);
const listen = server => new Promise(resolve => server.listen(0, '127.0.0.1', () => resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server => new Promise(resolve => server.close(resolve));
function remember(res, jar) { for(const h of res.headers.getSetCookie()){const [name,val] = h.split(';')[0].split('=');jar[name]=val;} }
const cookieHeader = jar => Object.entries(jar).map(([k,v])=>`${k}=${v}`).join('; ');

test('scope delegation never permits cross-community or elevated admin access', () => {
  assert.equal(canDelegateAdminScopes(['community:one','*'], ['community:two','users:read']), false);
  assert.equal(canDelegateAdminScopes(['community:one','*'], ['*']), false);
  assert.equal(canDelegateAdminScopes(['community:one','*'], ['users:read']), false);
  assert.equal(canDelegateAdminScopes(['community:one','users:read'], ['community:one','users:read']), true);
  assert.equal(canDelegateAdminScopes(['users:read'], ['users:read','users:write']), false);
  assert.equal(canDelegateAdminScopes(['*'], ['*']), true);
  assert.equal(canDelegateAdminScopes(['*'], []), false);
});

test('Console authenticated identity workflows route only explicit commands with CSRF and RBAC', async t => {
  const calls = [];
  let denied = false;
  const admin={id:'admin-1',email:'admin@example.org',scopes:['*'],isActive:true};
  const backend=createServer(async(req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    const body=chunks.length?JSON.parse(Buffer.concat(chunks).toString()):null;
    calls.push({path:req.url,method:req.method,body,authorization:req.headers.authorization});
    const send=(status,value)=>{res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(value));};
    if(req.url==='/api/auth/login')return send(200,{accessToken:'access-11',refreshToken:'refresh-11',account:admin,accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString()});
    if(req.headers.authorization!=='Bearer access-11')return send(401,{message:'No session'});
    if(req.url==='/api/auth/me')return send(200,{account:admin,principal:{id:admin.id,type:'user',scopes:['*']}});
    if(denied)return send(403,{message:'Forbidden'});
    if(req.url==='/api/auth/admin-accounts')return send(req.method==='GET'?200:201,req.method==='GET'?[admin]:{id:'admin-2',email:body.email,scopes:body.scopes});
    if(req.url==='/api/auth/admin-accounts/admin-2')return send(200,{id:'admin-2',...body});
    if(req.url==='/api/auth/sessions/ss1/revoke')return send(201,{id:'ss1',revokedAt:new Date().toISOString()});
    if(req.url==='/api/communities/c1/users')return send(req.method==='GET'?200:201,req.method==='GET'?[{id:'u1'}]:{id:'u1',...body});
    if(req.url==='/api/communities/c1/roles/permissions')return send(200,[{scope:'users:read'}]);
    if(req.url==='/api/communities/c1/roles')return send(req.method==='GET'?200:201,req.method==='GET'?[{id:'r1'}]:{id:'r1',...body});
    if(req.url==='/api/communities/c1/users/u1')return send(200,{id:'u1',...body});
    if(req.url==='/api/communities/c1/users/u1/roles')return send(201,{userId:'u1',roleId:body.roleId});
    if(req.url==='/api/communities/c1/users/u1/roles/r1')return send(200,{removed:true});
    if(req.url==='/api/communities/c1/roles/r1/permissions')return send(200,{id:'r1',scopes:body.scopes});
    return send(404,{message:'No such endpoint'});
  });
  const upstream=await listen(backend);t.after(()=>close(backend));
  const server=createServer();const origin=await listen(server);t.after(()=>close(server));
  server.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:upstream,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  const jar={};const request=(path,init={})=>fetch(origin+path,{redirect:'manual',...init});
  let r=await request('/console/api/data/admin-accounts');assert.equal(r.status,401);
  r=await request('/console/api/session/login',{method:'POST',headers:{origin,'content-type':'application/json'},body:JSON.stringify({email:admin.email,password:'password'})});
  assert.equal(r.status,200);remember(r,jar);
  r=await request('/console/api/session',{headers:{cookie:cookieHeader(jar)}});assert.equal(r.status,200);
  const csrf=(await r.json()).csrfToken;
  const call=(path,method,body={},override={})=>request('/console/api/'+path,{method,headers:{origin,cookie:cookieHeader(jar),'x-csrf-token':csrf,'content-type':'application/json',...override},...(method==='DELETE'?{}:{body:JSON.stringify(body)})});
  for(const path of ['/console/users','/console/roles','/console/admins']){r=await request(path);assert.equal(r.status,200,path);}
  for(const path of ['data/admin-accounts','data/communities/c1/users','data/communities/c1/roles','data/communities/c1/roles/permissions']){
    r=await request('/console/api/'+path,{headers:{cookie:cookieHeader(jar)}});assert.equal(r.status,200,path);
  }
  r=await call('identity/admin-accounts','POST',{email:'new@example.org',password:'some-strong-password',scopes:['users:read']});assert.equal(r.status,201);
  r=await call('identity/admin-accounts/admin-2','PATCH',{displayName:'Updated',scopes:['users:read'],isActive:false});assert.equal(r.status,200);
  r=await call('identity/communities/c1/users','POST',{provider:'telegram',externalId:'100',locale:'ru'});assert.equal(r.status,201);
  r=await call('identity/communities/c1/users/u1','PATCH',{username:'new-handle'});assert.equal(r.status,200);
  r=await call('identity/communities/c1/users/u1/roles','POST',{roleId:'r1'});assert.equal(r.status,201);
  r=await call('identity/communities/c1/users/u1/roles/r1','DELETE');assert.equal(r.status,200);
  r=await call('identity/communities/c1/roles','POST',{code:'operator',title:'Operator',priority:100,scopes:['users:read']});assert.equal(r.status,201);
  r=await call('identity/communities/c1/roles/r1/permissions','PUT',{scopes:[]});assert.equal(r.status,200);
  r=await call('sessions/ss1/revoke','POST');assert.equal(r.status,201);
  // Whitelist, CSRF, origin and schema rejection must happen before reaching the API.
  const count=()=>calls.filter(x=>x.path!=='/api/auth/me').length;
  const n=count();
  for(const [path,method,body] of [
    ['identity/admin-accounts/admin-2/password','POST',{password:'xyz'}],
    ['identity/admin-accounts','POST',{email:'new@example.org',password:'123',scopes:['*']}],
    ['identity/communities/c1/users/u1/roles/r1','PATCH',{scopes:[]}],
    ['identity/communities/c1/roles','POST',{code:'invalid role',title:'x',scopes:[]}],
    ['identity/communities/c1/users','POST',{provider:'telegram',externalId:'e',isAdmin:true}],
  ]) {r=await call(path,method,body);assert([400,404].includes(r.status),path);}
  r=await call('identity/communities/c1/roles','POST',{code:'tester',title:'Tester',scopes:[]},{'x-csrf-token':'incorrect'});assert.equal(r.status,403);
  r=await call('identity/communities/c1/roles','POST',{code:'tester',title:'Tester',scopes:[]},{origin:'https://other.invalid'});assert.equal(r.status,403);
  assert.equal(count(),n);
  denied=true;
  r=await call('identity/communities/c1/users/u1/roles','POST',{roleId:'r1'});assert.equal(r.status,403);
  assert(!calls.some(x=>x.path.includes('/password')));
});
