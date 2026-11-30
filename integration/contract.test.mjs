import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFile} from 'node:fs/promises';
import {pathToFileURL} from 'node:url';
import {resolve} from 'node:path';
import http from 'node:http';
import {once} from 'node:events';
import {gunzipSync} from 'node:zlib';
import {Client} from 'pg';
import {AnalysisRepository} from '../analysis-repository.js';
import {createTradeCache} from '../electron-client/src/backend/trade-cache.js';
import {prepareBroadcastData} from '../electron-client/src/backend/stream-payload.js';
import {createFrame,fanout} from '../electron-client/src/backend/stream-fanout.js';

test('Python candidate generation -> real PostgreSQL -> cache -> HTTP SSE -> terminal validation', {timeout:20000}, async()=>{
 const snapshot=JSON.parse(await readFile(process.env.CONTRACT_FIXTURE,'utf8'));
 const {validatePassiveCandidate}=await import(pathToFileURL(resolve(process.env.TERMINAL_VALIDATOR)).href);
 const db=new Client({connectionString:process.env.CONTRACT_DATABASE_URL});
 await db.connect();
 let server,request;
 try {
   await db.query(await readFile(new URL('./contract.sql',import.meta.url),'utf8'));
   const repo=new AnalysisRepository();
   await repo.insertComprehensiveTrades(db,snapshot,{asset:snapshot.asset,filename:'synthetic.json',datetime:new Date(snapshot.generated_at)},'synthetic.json');
   const cache=createTradeCache({connect:async()=>({query:(...args)=>db.query(...args),release(){}})});
   const rows=await cache.refresh('recent');
   assert.ok(rows.length>=4,'expected generated continuation and reversal in both directions');
   const payload=prepareBroadcastData(rows);
   const frame=createFrame('new-trades',{trades:payload});
   server=http.createServer(async(_req,res)=>{
     res.writeHead(200,{'Content-Type':'text/event-stream'});
     const result=await fanout([['test',res]],frame);
     assert.equal(result.sent,1);
     res.end();
   });
   server.listen(0,'127.0.0.1');
   await once(server,'listening');
   const received=await new Promise((resolve,reject)=>{
     request=http.get(`http://127.0.0.1:${server.address().port}/events`,res=>{
       let body='';res.setEncoding('utf8');res.on('data',c=>body+=c);res.on('end',()=>resolve(body));res.on('error',reject);
     });request.on('error',reject);
   });
   assert.equal(received,frame);
   const decoded=JSON.parse(gunzipSync(Buffer.from(received.slice(11).trim(),'base64')));
   const trades=decoded.data.trades;
   let reversals=0,continuations=0,breakouts=0;
   for(const trade of trades){
      const original=cache.findTrade(trade.id);
      assert.ok(original);
      assert.equal(trade.strategy,original.enhanced_data.selected_signal.strategy);
      const source=trade.strategy==='liquidation_reversal'?snapshot.ta_price_targets:snapshot.price_targets;
      const candidates=[...(source[trade.direction+'_targets']||[]),...(source.ranges||[])];
      assert.ok(candidates.some(c=>Number(c.entry_price??c.entry)===trade.entry_price&&Number(c.take_profit)===trade.target_price&&Number(c.stop_loss)===trade.stop_price),'trade geometry changed across persistence');
      assert.equal(trade.enhanced_data.available,true);
      assert.equal(trade.enhanced_data.clusters,undefined);
      const result=validatePassiveCandidate(trade,snapshot.current_price);
      if(trade.entry_mode==='breakout_candidate'){
        assert.equal(result.valid,false);breakouts++;
      }else{
        assert.equal(result.valid,true,result.reason);
      }
      if(trade.strategy==='liquidation_reversal')reversals++;
      if(trade.strategy==='liquidation_continuation')continuations++;
   }
   assert.ok(reversals>=2 && continuations>=2 && breakouts>=2);
   console.log(JSON.stringify({persisted_candidates:trades.length,reversals,continuations,breakouts_rejected:breakouts,transport:'real_loopback_http',database:'temporary_postgresql_table'}));
 }finally{
   request?.destroy();
   if(server)await new Promise(r=>server.close(r));
   await db.end();
 }
});
