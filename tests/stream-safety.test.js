import { test } from 'node:test';
import assert from 'node:assert/strict';
import { constantTimeEqual, isFreshTimestamp, positiveLimit } from '../electron-client/src/backend/stream-safety.js';

test('credentials must match and malformed inputs fail', () => {
    assert.equal(constantTimeEqual('example', 'example'), true);
    assert.equal(constantTimeEqual('example', 'wrong'), false);
    assert.equal(constantTimeEqual(undefined, 'example'), false);
    assert.equal(constantTimeEqual('é', 'e'), false);
});
test('timestamp age and future skew are bounded', () => {
    const now = 1000000;
    assert.equal(isFreshTimestamp(now - 300000, now, 300000), true);
    assert.equal(isFreshTimestamp(now - 300001, now, 300000), false);
    assert.equal(isFreshTimestamp(now + 30001, now, 300000), false);
    assert.equal(isFreshTimestamp(NaN, now, 300000), false);
});
test('connection limits use safe defaults', () => {
    assert.equal(positiveLimit('250', 1000), 250);
    assert.equal(positiveLimit('0', 1000), 1000);
    assert.equal(positiveLimit('invalid', 1000), 1000);
    assert.equal(positiveLimit(undefined, 0), 0);
});
