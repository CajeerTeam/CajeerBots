import test from 'node:test';
import assert from 'node:assert/strict';
import { evaluateProduction, waitForProduction, productionCapacitySql, verifyProductionCapacitySql, evaluatePilot } from './pilot-policy.mjs';
import { main } from './instance-ops.mjs';

const sample = Object.freeze({
  version:'1.0.14', health:{ api:true, runtime:true, worker:true },
  communities:8, botAccounts:12, activeBots:12, healthyBots:12,
  capacity:null, backlog:1, oldestDueMs:80, dead:0,
});
test('GA checks actual services and accepts capacity above historical pilot quotas',()=>{
  assert.deepEqual(evaluateProduction(sample),{passed:true,failures:[]});
  assert.equal(evaluatePilot(sample).passed,false);
});
test('GA fail-closed on partial snapshots, drift, backlog, dead letters, stale bots, and lingering pilot limits',()=>{
  for(const snapshot of [null,{}, ...[
    {version:'1.0.6'},{health:{api:true,runtime:false,worker:true}},
    {capacity:{id:1,maxCommunities:5,maxBotAccounts:10,communities:2,botAccounts:4}},
    {activeBots:13},{healthyBots:11},{botAccounts:-1},{communities:1.5},
    {backlog:-1},{backlog:1001},{oldestDueMs:300001},{oldestDueMs:NaN},{dead:1}
  ].map(p=>({...sample,...p}))]) assert.equal(evaluateProduction(snapshot).passed,false, JSON.stringify(snapshot));
});
test('GA capacity cutover removes only singleton quota row under producer locks, validation fails when it remains',()=>{
  assert.match(productionCapacitySql,/BEGIN; LOCK TABLE communities, bot_accounts IN SHARE ROW EXCLUSIVE MODE;/);
  assert.match(productionCapacitySql,/DELETE FROM pilot_capacity WHERE id=1; COMMIT;/);
  assert.match(verifyProductionCapacitySql,/NOT EXISTS \(SELECT 1 FROM pilot_capacity\)/);
  assert.doesNotMatch(productionCapacitySql,/DROP TABLE|TRUNCATE/);
});
test('GA readiness allows transient service recovery but rejects persistent/hard errors',async()=>{
  let calls=0;
  const good=await waitForProduction(async()=>({...sample,healthyBots:++calls===3?12:11}),{attempts:3,pause:async()=>{}});
  assert.equal(calls,3); assert.equal(good.passed,true);assert.equal(good.healthyBots,12);
  calls=0;
  const rejected=await waitForProduction(async()=>{calls++;return {...sample,capacity:{id:1}};},{attempts:3,pause:async()=>{}});
  assert.equal(rejected.passed,false);assert.equal(calls,1);
  await assert.rejects(waitForProduction(async()=>sample,{attempts:13}),/Invalid/);
});
test('GA deployment/upgrade commands require all exact arguments; never silently run a pilot command',async()=>{
  for(const a of [['ga-deploy','demo'],['ga-upgrade','demo'],['ga-resume','demo'],['ga-status','demo'],['ga-pause','demo']]) {
    await assert.rejects(main(a));
  }
});
