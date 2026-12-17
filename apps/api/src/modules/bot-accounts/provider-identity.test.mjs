import test from 'node:test';
import assert from 'node:assert/strict';
import { verifyProviderIdentity, CredentialVerificationError } from './provider-identity.ts';
const json = (value, status = 200) => new Response(JSON.stringify(value), { status, headers: { 'content-type': 'application/json' } });

test('Telegram: verify actual bot identity, reject invalid credential and wrong ID', async () => {
  const calls = [];
  const fetcher = async (url, init) => { calls.push([url,init]); return json({ ok:true,result:{is_bot:true,id:123,username:'real_bot'} }); };
  const result = await verifyProviderIdentity({provider:'telegram',mode:'polling',token:'123:valid-token'},fetcher);
  assert.deepEqual(result, {externalId:'123',username:'real_bot'});
  assert(calls[0][0].endsWith('/getMe') && calls[0][0].startsWith('https://api.telegram.org/'));
  await assert.rejects(verifyProviderIdentity({provider:'telegram',mode:'webhook',token:'123:valid-token',externalId:'456'},fetcher),CredentialVerificationError);
  await assert.rejects(verifyProviderIdentity({provider:'telegram',mode:'polling',token:'123:valid-token'}, async()=>json({ok:false,description:'unauthorized'},401)),CredentialVerificationError);
});

test('Discord: uses Bot authorization and refuses non-bot identity or unsupported webhook mode',async()=>{
  const fetcher=async(url, init)=>{
    assert.equal(url,'https://discord.com/api/v10/users/@me');
    assert.equal(init.headers.authorization,'Bot discord-secret');
    return json({id:'987',username:'service',bot:true});
  };
  assert.deepEqual(await verifyProviderIdentity({provider:'discord',mode:'polling',token:'discord-secret'},fetcher),{externalId:'987',username:'service'});
  await assert.rejects(verifyProviderIdentity({provider:'discord',mode:'webhook',token:'discord-secret'},fetcher),CredentialVerificationError);
  await assert.rejects(verifyProviderIdentity({provider:'discord',mode:'polling',token:'discord-secret'},async()=>json({id:'1',bot:false})),CredentialVerificationError);
});

test('VK: verifies token for requested group and selected transport',async()=>{
  const calls=[];
  const fetcher=async(url,init)=>{
    calls.push({url,params:new URLSearchParams(init.body)});
    return json({response:url.endsWith('getLongPollServer')?{server:'https://vk.com',key:'key',ts:'1'}:{items:[]}});
  };
  for(const mode of ['polling','webhook']){
    const result=await verifyProviderIdentity({provider:'vk',mode,externalId:'4312',token:'vk-group-token'},fetcher);
    assert.equal(result.externalId,'4312');
  }
  assert(calls.every(call=>call.params.get('group_id')==='4312'&&call.params.get('access_token')==='vk-group-token'));
  assert.equal(calls[0].url,'https://api.vk.com/method/groups.getLongPollServer');
  assert.equal(calls[1].url,'https://api.vk.com/method/groups.getCallbackServers');
  await assert.rejects(verifyProviderIdentity({provider:'vk',mode:'polling',externalId:'43',token:'vk-group-token'},async()=>json({error:{error_code:15}})),CredentialVerificationError);
  await assert.rejects(verifyProviderIdentity({provider:'vk',mode:'polling',externalId:'groupname',token:'vk-group-token'},fetcher),CredentialVerificationError);
});

test('Credential verification fails closed on upstream error and malformed token',async()=>{
  const result=verifyProviderIdentity({provider:'telegram',mode:'polling',token:'123:valid-token'},async()=>{throw new Error('sensitive backend details');});
  await assert.rejects(result,e=>e instanceof CredentialVerificationError&&e.unavailable&&!e.message.includes('sensitive'));
  await assert.rejects(verifyProviderIdentity({provider:'telegram',mode:'polling',token:'secret\nnewline'},async()=>assert.fail('never reach network')),CredentialVerificationError);
  await assert.rejects(verifyProviderIdentity({provider:'telegram',mode:'polling',token:'123:valid-token'},async()=>new Response('x'.repeat(40000))),e=>e.unavailable===true);
});
