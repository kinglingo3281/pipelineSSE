import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createV3Handler} from '../electron-client/src/backend/v3-ingestion.js';
function response(){return {code:0,body:null,status(n){this.code=n;return this},json(body){this.body=body;return this}}}
test('write endpoint fails closed and rejects invalid geometry before DB',async()=>{
 const pool={connect:async()=>{throw Error('must not connect')}};
 for(const [env,auth,signal,code] of [[{},'','',503],[{V3_WEBHOOK_SECRET:'test'},'wrong','',401],[{V3_WEBHOOK_SECRET:'test'},'Bearer test','BTC/USDT LONG Entry: 100 TP: 95 SL: 90',400]]){
  const res=response();await createV3Handler({ssePool:pool,log(){},env})({headers:{authorization:auth},body:{signal},ip:'local'},res);assert.equal(res.code,code);
 }
});
