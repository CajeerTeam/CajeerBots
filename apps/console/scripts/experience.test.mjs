import test from 'node:test';
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawnSync } from 'node:child_process';
import { createConsoleHandler } from '../server.mjs';
import { normalizedText, searchEntries, paginateEntries, mountExplorer, clearExplorerState } from '../public/explorer.js';

const entries = [
  {label:'Служебный бот', search:'Служебный бот Telegram 100', facets:{provider:'telegram'}},
  {label:'Анна', search:'Анна VK 200', facets:{provider:'vk'}},
  {label:'Сборщик', search:'Сборщик Discord 300', facets:{provider:'discord'}},
  {label:'Бот VK', search:'Бот VK 400', facets:{provider:'vk'}},
];
test('1.0.14: Unicode search, multiple terms, tenant-safe static filtering and sort', () => {
  assert.equal(normalizedText('  БОТ  '), 'бот');
  assert.deepEqual(searchEntries(entries, {query:'бот'}).map(x=>x.label), ['Служебный бот','Бот VK']);
  assert.deepEqual(searchEntries(entries, {query:'vk 400',facets:{provider:'vk'}}).map(x=>x.label), ['Бот VK']);
  assert.equal(searchEntries(entries, {query:'vk',facets:{provider:'telegram'}}).length,0);
  assert.equal(searchEntries(entries, {query:'\uFF21\uFF22'}).length,0);
  assert.deepEqual(searchEntries(entries, {sort:'asc'}).map(x=>x.label), ['Анна','Бот VK','Сборщик','Служебный бот']);
  assert.equal(searchEntries(entries, {query:'<img src=x onerror=alert(1)>'}).length,0);
  assert.equal(entries.length,4,'Filtering must not modify the source collection');
});
test('1.0.14: pagination clamps stale pages after a filter and avoids negative indexes',()=>{
  assert.deepEqual(paginateEntries(entries,2,2),{rows:entries.slice(2),page:2,pages:2,total:4,from:3,to:4});
  assert.equal(paginateEntries(entries,999,3).page,2);
  assert.equal(paginateEntries(entries,-4,3).page,1);
  assert.equal(paginateEntries([],999,10).from,0);
  assert.equal(paginateEntries([],999,10).to,0);
  assert.equal(paginateEntries(entries,2,0).rows.length,4);
});
const listen = server => new Promise(resolve=>server.listen(0,'127.0.0.1',()=>resolve(`http://127.0.0.1:${server.address().port}`)));
const close = server=>new Promise(resolve=>server.close(resolve));
test('1.0.14: built UI loads module under CSP and data comes only from authorized upstream',async t=>{
  const build=spawnSync(process.execPath,['scripts/build.mjs'],{cwd:new URL('../',import.meta.url),encoding:'utf8'});
  assert.equal(build.status,0,build.stderr);
  const upstreamRequests=[];
  const upstream=createServer(async(req,res)=>{
    const chunks=[];for await(const chunk of req)chunks.push(chunk);
    upstreamRequests.push({path:req.url,headers:req.headers});
    const send=(status,value)=>{res.writeHead(status,{'content-type':'application/json'});res.end(JSON.stringify(value));};
    if(req.url==='/api/auth/login')return send(201,{accessToken:'test-access',refreshToken:'test-refresh',account:{id:'a',email:'a@example.org'},accessTokenExpiresAt:new Date(Date.now()+3600e3).toISOString(),refreshTokenExpiresAt:new Date(Date.now()+86400e3).toISOString()});
    if(req.headers.authorization!=='Bearer test-access')return send(401,{error:'Unauthorized'});
    if(req.url==='/api/auth/me')return send(200,{account:{id:'a',email:'a@example.org'},principal:{scopes:['*']}});
    if(req.url==='/api/communities')return send(200,[{id:'com1',title:'Тест',slug:'test'}]);
    if(req.url==='/api/communities/com1/bot-accounts')return send(200,[{id:'b1',provider:'telegram',username:'Служебный',isActive:true},{id:'b2',provider:'vk',username:'Помощник',isActive:false}]);
    if(req.url==='/api/communities/com1/bot-runtime/status')return send(200,[{accountId:'b1',runtime:{status:'running',stale:false}}]);
    if(req.url==='/api/health')return send(200,{status:'ok',checks:{database:{status:'ok'}}});
    if(req.url==='/api/system/report')return send(200,{version:'1.0.14'});
    if(req.url==='/api/observability/summary')return send(200,{activeAlertRules:2});
    if(req.url==='/api/observability/incidents')return send(200,[{code:'test-incident',severity:'warning',status:'open'}]);
    return send(404,{error:'Not found'});
  });
  const apiUrl=await listen(upstream);t.after(()=>close(upstream));
  const frontend=createServer();const origin=await listen(frontend);t.after(()=>close(frontend));
  frontend.on('request',createConsoleHandler({CONSOLE_PUBLIC_ORIGIN:origin,CONSOLE_API_URL:apiUrl,CONSOLE_ALLOW_INSECURE_COOKIES:'true'}));
  const fetchPage=(path,init={})=>fetch(origin+path,{redirect:'manual',...init});
  let response=await fetchPage('/console/explorer.js');assert.equal(response.status,200);assert.match(response.headers.get('content-type'),/javascript/);
  assert.match(await response.text(),/mountExplorer/);
  response=await fetchPage('/console/app.js');assert.equal(response.status,200);assert.match(await response.text(),/from '\.\/explorer\.js'/);
  assert.match(response.headers.get('content-security-policy'),/script-src 'self'/);
  response=await fetchPage('/console/api/data/communities');assert.equal(response.status,401);
  response=await fetchPage('/console/api/data/unknown-explorer-admin');assert.equal(response.status,404);
  response=await fetchPage('/console/api/session/login',{method:'POST',headers:{origin,'content-type':'application/json'},body:JSON.stringify({email:'a@example.org',password:'test-password'})});
  assert.equal(response.status,200);
  const cookies=response.headers.getSetCookie().map(x=>x.split(';')[0]).join('; ');
  for(const [path, expected] of [['communities',1],['communities/com1/bot-accounts',2],['communities/com1/bot-runtime/status',1],['observability/incidents',1]]){
    const res=await fetchPage(`/console/api/data/${path}`,{headers:{cookie:cookies}});
    assert.equal(res.status,200,path); assert.equal((await res.json()).length,expected);
  }
  assert(upstreamRequests.filter(x=>x.path.includes('/bot-accounts')).every(x=>x.headers.authorization==='Bearer test-access'));
  assert(!upstreamRequests.some(x=>x.path.includes('unknown-explorer')));
});

test('1.0.14: live explorer controls filter, paginate and render text without HTML interpolation',()=>{
  const oldDocument = globalThis.document;
  class Element {
    constructor(tag){this.tagName=tag;this.children=[];this.handlers={};this.textContent='';this.value='';this.attributes={};this.disabled=false;this.isConnected=true;}
    append(...children){this.children.push(...children);}
    replaceChildren(...children){this.children=[...children];}
    setAttribute(name,value){this.attributes[name]=value;}
    addEventListener(name,callback){this.handlers[name]=callback;}
    fire(name){this.handlers[name]?.();}
  }
  globalThis.document={createElement: tag => new Element(tag)};
  try {
    clearExplorerState();
    const host=new Element('section');
    const items=Array.from({length:13},(_,i)=>({label:`entry-${i}`,search:`entry ${i}`,facets:{group:i%2?'odd':'even'},render:()=>{const el=new Element('div');el.textContent=`record-${i}`;return el;}}));
    const explorer=mountExplorer(host,items,{key:'test-list',pageSize:5,facets:[{key:'group',label:'Группа',options:[['odd','Нечётные'],['even','Чётные']]}]});
    assert.equal(host.children.length,4);
    const [toolbar,summary,list,pagination]=host.children;
    assert.equal(list.children.length,5);
    assert.equal(summary.textContent,'Показано 1–5 из 13');
    pagination.children.at(-1).fire('click');
    assert.equal(explorer.state.page,2);
    assert.equal(list.children.length,5);
    const input=toolbar.children[0];input.value='entry 11';input.fire('input');
    assert.equal(list.children.length,1);
    assert.equal(list.children[0].textContent,'record-11');
    assert.equal(explorer.state.page,1);
    input.value='';input.fire('input');
    const facet=toolbar.children[1];facet.value='even';facet.fire('change');
    assert.equal(list.children.length,5);
    assert.equal(summary.textContent,'Показано 1–5 из 7 (всего: 13)');
  } finally { globalThis.document=oldDocument;clearExplorerState(); }
});
