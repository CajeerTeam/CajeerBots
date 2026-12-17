import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawnSync } from 'node:child_process';
import { createConsoleHandler } from '../apps/console/server.mjs';
import { verifyLiveConsole } from './console-live-acceptance.mjs';

const listen = server => new Promise(resolve => server.listen(0,'127.0.0.1',()=>resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server => new Promise(resolve => {server.close(resolve);server.closeAllConnections();});
const json = (res,status,payload) => {res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(payload));};

test('1.0.14: real Console HTTP acceptance performs transactional create, RBAC, cookie, CSRF, audit and logout flows', async t => {
  const build=spawnSync(process.execPath,['scripts/build.mjs'],{cwd:new URL('../apps/console/',import.meta.url),encoding:'utf8'});
  assert.equal(build.status,0,build.stderr);
  const state={loggedIn:false,revoked:false,created:null,requested:[]};
  const upstream=createServer(async (req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    const body=chunks.length?JSON.parse(Buffer.concat(chunks).toString()):{};
    state.requested.push(req.url);
    if(req.url==='/api/auth/admin/bootstrap') return json(res,201,{id:'acceptance-admin'});
    if(req.url==='/api/auth/login') {state.loggedIn=true;return json(res,201,{account:{id:'qa',email:body.email},accessToken:'acceptance-token',refreshToken:'acceptance-refresh',accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString()});}
    if(req.url==='/api/auth/logout'){state.revoked=true;return json(res,200,{ok:true});}
    if(req.headers.authorization!=='Bearer acceptance-token'||state.revoked)return json(res,401,{error:'Unauthorized'});
    if(req.url==='/api/auth/me')return json(res,200,{account:{id:'qa',email:'acceptance-00000001@example.invalid'},principal:{scopes:['*']}});
    if(req.url==='/api/communities' && req.method==='POST') {state.created={id:'community-qa',...body};return json(res,201,state.created);}
    if(req.url==='/api/communities' && req.method==='GET')return json(res,200,state.created?[state.created]:[]);
    if(req.url==='/api/communities/community-qa')return json(res,200,state.created);
    if(req.url==='/api/communities/community-qa/bot-accounts')return json(res,200,[]);
    if(req.url==='/api/audit')return json(res,200,state.created?[{resource:'community',resourceId:'community-qa',action:'community.create'}]:[]);
    return json(res,404,{error:'Not found'});
  });
  const api=await listen(upstream);t.after(()=>close(upstream));
  const frontend=createServer();const consoleUrl=await listen(frontend);t.after(()=>close(frontend));
  frontend.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:'https://bots.example.org',CONSOLE_API_URL:api}));
  const result=await verifyLiveConsole({api,consoleUrl,publicOrigin:'https://bots.example.org',adminToken:'fixture-secret-very-long',id:'00000001'});
  assert.deepEqual(result,{passed:true,communityCreated:true,auditVerified:true,csrfVerified:true,sessionRevoked:true});
  assert.equal(state.revoked,true);
  assert.equal(state.created.slug,'acceptance-00000001');
  assert(state.requested.includes('/api/auth/admin/bootstrap'));
  assert(state.requested.includes('/api/audit'));
});

test('1.0.14: acceptance refuses to run without HTTPS origin or bootstrap token', async()=>{
  await assert.rejects(verifyLiveConsole({publicOrigin:'http://evil.example',adminToken:'secret-secret-secret',id:'00000001'}),/HTTPS public origin/);
  await assert.rejects(verifyLiveConsole({publicOrigin:'https://bots.example.org',adminToken:'short',id:'00000001'}),/Bootstrap token missing/);
});
