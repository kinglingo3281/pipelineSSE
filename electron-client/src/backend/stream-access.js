import crypto from 'node:crypto';
import {constantTimeEqual,isFreshTimestamp} from './stream-safety.js';
export function createStreamAccess({key,timeout=300000,windowMs=10000,maxAttempts=30,log=()=>{}}) {
 const CLIENT_AUTH_KEY=key,AUTH_TIMEOUT=timeout,FAILED_ATTEMPT_WINDOW=windowMs,MAX_FAILED_ATTEMPTS=maxAttempts;
 const failedAttempts=new Map();
// Security functions
function checkFailedAuthLimit(ip) {
    const now = Date.now();
    const attempts = failedAttempts.get(ip) || [];
    const recent = attempts.filter(time => now - time < FAILED_ATTEMPT_WINDOW);
    
    if (MAX_FAILED_ATTEMPTS > 0 && recent.length >= MAX_FAILED_ATTEMPTS) {
        log('warn', `IP ${ip} blocked: ${recent.length} failed auth attempts`);
        return false;
    }
    
    return true;
}

function recordFailedAuth(ip) {
    const now = Date.now();
    const attempts = failedAttempts.get(ip) || [];
    attempts.push(now);
    
    // CRITICAL FIX: Remove old attempts to prevent memory leak
    const recentAttempts = attempts.filter(time => now - time < FAILED_ATTEMPT_WINDOW);
    failedAttempts.set(ip, recentAttempts);
    
    // Cleanup: If no recent attempts, remove entry entirely
    if (recentAttempts.length === 0) {
        failedAttempts.delete(ip);
    }
}

// Auth validation function
function validateAuth(signature, timestamp, clientId) {
    try {
        // Check timestamp (5 minute window)
        const now = Date.now();
        const requestTime = parseInt(timestamp);
        if (!isFreshTimestamp(requestTime, now, AUTH_TIMEOUT)) {
            log('warn', `Auth expired for ${clientId}: ${now - requestTime}ms old`);
            return false;
        }

        // Generate expected signature
        const challenge = `${timestamp}:${clientId}`;
        const expected = crypto.createHmac('sha256', CLIENT_AUTH_KEY)
            .update(challenge)
            .digest('hex');
        
        const isValid = constantTimeEqual(signature, expected);
        if (!isValid) {
            log('warn', `Invalid signature for ${clientId}`);
        }
        
        return isValid;
    } catch (error) {
        log('error', 'Auth validation error:', error.message);
        return false;
    }
}


 return {failedAttempts,checkFailedAuthLimit,recordFailedAuth,validateAuth};
}
