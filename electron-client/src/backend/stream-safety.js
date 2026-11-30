import { timingSafeEqual } from 'node:crypto';

export function constantTimeEqual(actual, expected) {
    if (typeof actual !== 'string' || typeof expected !== 'string') return false;
    const a = Buffer.from(actual);
    const b = Buffer.from(expected);
    return a.length === b.length && timingSafeEqual(a, b);
}

export function isFreshTimestamp(timestamp, now, maxAge, futureSkew = 30000) {
    return Number.isSafeInteger(timestamp) && timestamp > 0 &&
        timestamp <= now + futureSkew && now - timestamp <= maxAge;
}

export function positiveLimit(value, fallback) {
    if (value === undefined || String(value).trim() === '') return fallback;
    const parsed = Number(value);
    return Number.isSafeInteger(parsed) && parsed > 0 ? parsed : fallback;
}
