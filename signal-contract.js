/** Normalize analytical candidates before persistence or distribution. */
function finite(value) {
    if (value === null || value === undefined || typeof value === 'boolean' || String(value).trim() === '') return null;
    const number = Number(value);
    return Number.isFinite(number) ? number : null;
}
export function normalizeCandidate(target, direction, type, currentPrice) {
    if (!target || !['long', 'short'].includes(direction)) return null;
    const entry = finite(target.entry_price ?? target.entry);
    const take = finite(target.take_profit ?? target.target_price);
    const stop = finite(target.stop_loss ?? target.stop_price);
    const current = finite(currentPrice);
    if ([entry, take, stop, current].some(v => v === null || v <= 0) || entry === current) return null;
    if (direction === 'long' ? !(stop < entry && entry < take) : !(take < entry && entry < stop)) return null;
    const passive = direction === 'long' ? entry < current : entry > current;
    const mode = passive ? 'passive_limit' : 'breakout_candidate';
    if (target.entry_mode && target.entry_mode !== mode) return null;
    const strategy = target.strategy ?? (type === 'standard' ? 'liquidation_continuation' : 'liquidation_reversal');
    if (!['liquidation_continuation', 'liquidation_reversal'].includes(strategy)) return null;
    if (strategy === 'liquidation_reversal' && !passive) return null;
    const liquidationSide = strategy === 'liquidation_reversal' ? direction : direction === 'long' ? 'short' : 'long';
    if (target.liquidation_side && target.liquidation_side !== liquidationSide) return null;
    return { ...target, direction, type, strategy, liquidation_side: liquidationSide, entry_mode: mode,
        entry_price: entry, take_profit: take, stop_loss: stop,
        cluster_price: target.cluster_price ?? (target.take_profit != null ? target.target_price ?? null : null),
        risk_reward: Math.abs(take - entry) / Math.abs(entry - stop) };
}
export function collectTradeCandidates(data) {
    const candidates = [];
    const seen = new Set();
    for (const [source, type] of [[data.price_targets, 'standard'], [data.ta_price_targets, 'ta_based']]) {
        for (const direction of ['long', 'short']) {
            for (const target of source?.[`${direction}_targets`] || []) {
                const normalized = normalizeCandidate(target, direction, type, data.current_price);
                if (!normalized) continue;
                const key = [type, direction, normalized.entry_price, normalized.take_profit, normalized.stop_loss].join(':');
                if (seen.has(key)) continue;
                seen.add(key);
                candidates.push(normalized);
            }
        }
    }
    for (const range of data.ta_price_targets?.ranges || []) {
        const normalized = normalizeCandidate(range, range.direction, 'ta_range', data.current_price);
        if (!normalized) continue;
        const key = ['ta_range', normalized.direction, normalized.entry_price, normalized.take_profit, normalized.stop_loss].join(':');
        if (seen.has(key)) continue;
        seen.add(key);
        candidates.push(normalized);
    }
    return candidates;
}
