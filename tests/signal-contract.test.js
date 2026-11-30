import { test } from 'node:test';
import assert from 'node:assert/strict';
import { normalizeCandidate, collectTradeCandidates } from '../signal-contract.js';
test('persists actual take profit rather than liquidation cluster center', () => {
    const signal = normalizeCandidate({entry_price:95, stop_loss:92, take_profit:103, target_price:94}, 'long', 'ta_based', 100);
    assert.equal(signal.take_profit, 103);
    assert.equal(signal.cluster_price, 94);
    assert.equal(signal.entry_mode, 'passive_limit');
    assert.equal(signal.liquidation_side, 'long');
});
test('invalid geometry and entry-mode disagreement are rejected', () => {
    assert.equal(normalizeCandidate({entry_price:95,stop_loss:97,take_profit:100},'long','ta_based',100),null);
    assert.equal(normalizeCandidate({entry_price:105,stop_loss:102,take_profit:110,entry_mode:'passive_limit'},'long','standard',100),null);
});
test('continuation retains breakout candidate metadata without converting to a limit', () => {
    const candidate = normalizeCandidate({entry_price:105,stop_loss:102,take_profit:110},'long','standard',100);
    assert.equal(candidate.entry_mode,'breakout_candidate');
    assert.equal(candidate.liquidation_side,'short');
});
test('empty analysis produces no fabricated trade', () => {
    assert.deepEqual(collectTradeCandidates({current_price:100,price_targets:{long_targets:[]}}),[]);
});
test('identical records within a signal type are deduplicated', () => {
    const t = {entry_price:95,stop_loss:92,take_profit:100};
    assert.equal(collectTradeCandidates({current_price:100,ta_price_targets:{long_targets:[t,t]}}).length,1);
});
