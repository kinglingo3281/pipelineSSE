import {test} from 'node:test';
import assert from 'node:assert/strict';
import {createTradeCache} from '../electron-client/src/backend/trade-cache.js';
import {prepareBroadcastData} from '../electron-client/src/backend/stream-payload.js';
test('refreshes coalesce and cache indexed lookups are exact',async()=>{
 let calls=0, released=0;
 const rows=[{id:1,enhanced_data:{selected_signal:{entry_mode:'passive_limit'}}}];
 const pool={connect:async()=>({query:async()=>{calls++;return {rows}},release:()=>released++})};
 const cache=createTradeCache(pool,{clock:()=>123});
 await Promise.all([cache.refresh('recent'),cache.refresh('recent')]);
 assert.equal(calls,1); assert.equal(released,1);
 assert.equal(cache.findTrade('1'),rows[0]);assert.equal(cache.findTrade('1x'),undefined);
 assert.equal(cache.state.recent.ready,true);
 assert.equal(prepareBroadcastData(rows)[0].entry_mode,'passive_limit');
});
test('successful empty refresh is ready and failed refresh retains prior data',async()=>{
 let fail=false;
 const cache=createTradeCache({connect:async()=>({query:async()=>{if(fail)throw Error('offline');return {rows:[]}},release(){}})});
 await cache.refresh('historical');fail=true;
 await assert.rejects(cache.refresh('historical'),/offline/);
 assert.equal(cache.state.historical.ready,true);
});
