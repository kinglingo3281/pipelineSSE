// Real loopback HTTP sockets, production wire framing and fanout; no DB or external network.
import http from 'node:http';
import { once } from 'node:events';
import { performance } from 'node:perf_hooks';
import { createFrame, fanout } from '../electron-client/src/backend/stream-fanout.js';
const clients = Number(process.env.BENCH_CLIENTS || 200);
const rounds = Number(process.env.BENCH_ROUNDS || 20);
const rows = Number(process.env.BENCH_ROWS || 500);
const active = new Map();
const sockets = [];
let received = 0;
let invalidFrames = 0;
let nextId = 0;
const expected = [];
const perClient = Array(clients).fill(0);
const server = http.createServer((req,res) => {
    const id = nextId++;
    res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache'});
    res.write(': ready\n\n');
    active.set(id,res);
    res.on('close',()=>active.delete(id));
});
server.listen(0,'127.0.0.1');
await once(server,'listening');
const url = `http://127.0.0.1:${server.address().port}/events`;
const before = process.memoryUsage().rss;
try {
    await Promise.all(Array.from({length:clients},(_,index)=>new Promise((resolve,reject)=>{
        const req = http.get(url,{agent:false},res=>{
            let buffer = '';
            res.setEncoding('utf8');
            res.on('data',chunk=>{
                buffer += chunk;
                let end;
                while ((end=buffer.indexOf('\n\n'))!==-1) {
                    const frame=buffer.slice(0,end); buffer=buffer.slice(end+2);
                    if (frame.startsWith('data: GZIP:')) {
                        if(frame !== expected[perClient[index]]) invalidFrames++;
                        perClient[index]++;
                        received++;
                    }
                }
            });
            res.on('error',reject);
            resolve();
        });
        sockets.push(req); req.on('error',reject);
    })));
    const payload = Array.from({length:rows},(_,i)=>({id:i,asset:'SYNTH',entry_price:100+i/100,
        target_price:105+i/100,stop_price:95+i/100,confidence:.7,created_at:'2025-01-01T00:00:00Z'}));
    const times = [];
    let failed = 0;
    let wireBytes = 0;
    for(let i=0;i<rounds;i++){
        const start = performance.now();
        const frame = createFrame('new-trades',{trades:payload,sequence:i});
        expected.push(frame.trimEnd());
        wireBytes += Buffer.byteLength(frame)*clients;
        const result = await fanout(Array.from(active.entries()),frame,{onFailure:(_,res)=>res.destroy()});
        failed += result.failed;
        times.push(performance.now()-start);
    }
    const deadline = performance.now()+10000;
    while(received<clients*rounds && performance.now()<deadline) await new Promise(r=>setTimeout(r,10));
    times.sort((a,b)=>a-b);
    const report={clients,rounds,rows_per_message:rows,expected_frames:clients*rounds,
        received_frames:received,failed_writes:failed,invalid_frames:invalidFrames,
        complete_clients:perClient.filter(n=>n===rounds).length,wire_bytes:wireBytes,
        p95_fanout_ms:Number(times[Math.ceil(times.length*.95)-1].toFixed(2)),
        rss_delta_mib:Number(((process.memoryUsage().rss-before)/1048576).toFixed(2))};
    console.log(JSON.stringify(report,null,2));
    if(received!==clients*rounds || failed || invalidFrames || perClient.some(n=>n!==rounds)) process.exitCode=1;
} finally {
    for(const req of sockets) req.destroy();
    for(const res of active.values()) res.destroy();
    server.close();
}
