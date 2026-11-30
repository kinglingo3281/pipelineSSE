import {test} from 'node:test';
import assert from 'node:assert/strict';
import {EventEmitter} from 'node:events';
import {gunzipSync} from 'node:zlib';
import {createFrame, writeFrame, fanout} from '../electron-client/src/backend/stream-fanout.js';
class FakeResponse extends EventEmitter {
    writableLength = 0;
    destroyed = false;
    writableEnded = false;
    writes = [];
    constructor(accept = true) { super(); this.accept = accept; }
    write(value) { this.writes.push(value); return this.accept; }
}
test('wire format remains gzip/base64 SSE compatible', () => {
    const frame = createFrame('new-trades', [{id:1}]);
    const decoded = JSON.parse(gunzipSync(Buffer.from(frame.slice(11).trim(), 'base64')));
    assert.equal(decoded.type, 'new-trades');
    assert.deepEqual(decoded.data, [{id:1}]);
});
test('drain timeout releases every listener', async () => {
    const res = new FakeResponse(false);
    await assert.rejects(writeFrame(res, 'data: x\n\n', {timeoutMs:5}), /timeout/);
    for (const event of ['drain','close','error']) assert.equal(res.listenerCount(event),0);
});
test('successful drain cleans up and overlapping writes are rejected', async () => {
    const res = new FakeResponse(false);
    const first = writeFrame(res, 'x');
    await assert.rejects(writeFrame(res,'y'),/buffer limit/);
    res.emit('drain');
    await first;
    assert.equal(res.listenerCount('drain'),0);
    assert.deepEqual(res.writes,['x']);
});
test('healthy streams receive frames without waiting for stalled streams', async () => {
    const slow = new FakeResponse(false);
    const fast = new FakeResponse();
    const result = fanout([['slow',slow],['fast',fast]],'data',{timeoutMs:5});
    assert.equal(fast.writes.length,1);
    assert.deepEqual(await result,{sent:1,failed:1});
});
