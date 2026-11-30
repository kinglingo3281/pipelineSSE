import { gzipSync } from 'node:zlib';

const pendingDrain = new WeakMap();
export function createFrame(type, data, compressed = true) {
    const json = JSON.stringify({type, data, timestamp: new Date().toISOString()});
    return compressed ? `data: GZIP:${gzipSync(json).toString('base64')}\n\n` : `data: ${json}\n\n`;
}

// Each response can have at most one outstanding backpressure wait. If another
// broadcast arrives while a client is stalled, disconnect instead of queueing.
export async function writeFrame(res, frame, {timeoutMs = 5000, maxBufferedBytes = 2097152} = {}) {
    if (res.destroyed || res.writableEnded) throw new Error('Stream closed');
    if (pendingDrain.has(res) || res.writableLength + Buffer.byteLength(frame) > maxBufferedBytes) {
        throw new Error('Stream buffer limit exceeded');
    }
    if (res.write(frame)) return;
    await new Promise((resolve, reject) => {
        let timer;
        const finish = (error) => {
            clearTimeout(timer);
            res.off('drain', drain);
            res.off('close', close);
            res.off('error', errorEvent);
            pendingDrain.delete(res);
            error ? reject(error) : resolve();
        };
        const drain = () => finish();
        const close = () => finish(new Error('Stream closed before drain'));
        const errorEvent = error => finish(error);
        pendingDrain.set(res, true);
        res.once('drain', drain);
        res.once('close', close);
        res.once('error', errorEvent);
        timer = setTimeout(() => finish(new Error('Stream drain timeout')), timeoutMs);
        if (res.destroyed || res.writableEnded) close();
    });
}
export async function fanout(clients, frame, options = {}) {
    // Start writes together; a slow client cannot hold a healthy client behind it.
    const results = await Promise.all(clients.map(async ([id, res]) => {
        try {
            await writeFrame(res, frame, options);
            return true;
        } catch (error) {
            options.onFailure?.(id, res, error);
            return false;
        }
    }));
    const sent = results.filter(Boolean).length;
    return {sent, failed: results.length - sent};
}
