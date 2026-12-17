// Real GA capacity cutover acceptance against disposable PostgreSQL only.
import assert from 'node:assert/strict';
import { PrismaClient } from '../prisma/generated/client/index.js';
import { productionCapacitySql, verifyProductionCapacitySql } from './pilot-policy.mjs';
assert.equal(process.env.CAJEER_REHEARSAL_ISOLATED, '1', 'Refusing to mutate a non-rehearsal database');
const db = new PrismaClient();
const created = [];
try {
  assert(await db.pilotCapacity.findUnique({where:{id:1}}), 'Pilot capacity required before GA cutover');
  await db.$transaction(async tx => {
    for (const sql of productionCapacitySql.split(';').map(x=>x.trim()).filter(x=>x && x!=='BEGIN' && x!=='COMMIT')) await tx.$executeRawUnsafe(sql);
  });
  const [verification] = await db.$queryRawUnsafe(verifyProductionCapacitySql);
  assert.equal(Object.values(verification)[0],'ok');
  assert.equal(await db.pilotCapacity.count(),0);
  for(let i=0;i<6;i++) {
    const community=await db.community.create({data:{slug:`ga-capacity-${i}`,title:`GA capacity ${i}`}});
    created.push(community.id);
  }
  assert((await db.community.count())>5, 'GA must support more than five communities');
  for(let i=0;i<11;i++) {
    await db.botAccount.create({data:{communityId:created[0],provider:'telegram',externalId:`ga-capacity-${i}`,isActive:false}});
  }
  assert((await db.botAccount.count())>10, 'GA must support more than ten bot accounts');
  const result={passed:true,capacityReleased:true,communitiesCreated:6,botsCreated:11};
  console.log(JSON.stringify(result));
} finally {
  for(const id of created.reverse()) await db.community.delete({where:{id}}).catch(()=>{});
  await db.$disconnect();
}
