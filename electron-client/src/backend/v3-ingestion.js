import {constantTimeEqual} from './stream-safety.js';
// V3 Signal Webhook Endpoint - Authenticated
export function createV3Handler({ssePool,log,env=process.env}) {
return async (req, res) => {
    const clientIP = req.ip || req.connection.remoteAddress;
    
    try {
        // STEP 1: Authentication - Validate Bearer token (OPTIONAL)
        const authHeader = req.headers.authorization;
        const webhookSecret = env.V3_WEBHOOK_SECRET;
        
        // The read-only stream is separate from signal ingestion. Never accept writes
        // if the operator has not configured a server-to-server credential.
        if (!webhookSecret || !webhookSecret.trim()) {
            log('error', 'V3 webhook is unavailable: missing server configuration');
            return res.status(503).json({ error: 'Signal ingestion unavailable' });
        }
        if (!constantTimeEqual(authHeader, `Bearer ${webhookSecret}`)) {
            log('warn', 'V3 webhook: Unauthorized request', { clientIP });
            return res.status(401).json({ error: 'Unauthorized' });
        }

        // STEP 2: Validate payload format
        const { signal } = req.body || {};
        
        if (!signal || typeof signal !== 'string') {
            log('warn', `V3 webhook: Invalid payload from ${clientIP}`, { body: req.body });
            return res.status(400).json({ 
                error: 'Bad Request',
                message: 'Missing or invalid "signal" field in payload'
            });
        }
        
        // STEP 3: Parse signal text
        // Expected format: "🟢 BTC/USDT LONG\nEntry: 45000.50\nTP: 48000.00\nSL: 43500.00"
        
        // Extract trading pair (e.g., "BTC/USDT")
        const pairMatch = signal.match(/([A-Z0-9]{2,10})\/([A-Z]{2,5})/);
        if (!pairMatch) {
            log('warn', `V3 webhook: No valid pair found in signal from ${clientIP}`, { signal });
            return res.status(400).json({ 
                error: 'Invalid Signal Format',
                message: 'Could not extract trading pair (expected format: BTC/USDT)'
            });
        }
        const asset = pairMatch[1]; // Just base asset: "BTC" from "BTC/USDT"
        
        // Extract direction (case-insensitive, word boundary)
        const direction = /\blong\b/i.test(signal) ? 'long' : /\bshort\b/i.test(signal) ? 'short' : null;
        if (!direction) {
            log('warn', `V3 webhook: No direction found in signal from ${clientIP}`, { signal });
            return res.status(400).json({ 
                error: 'Invalid Signal Format',
                message: 'Could not extract direction (expected LONG or SHORT in message)'
            });
        }
        
        // Extract prices using regex (handles "- Entry:" format)
        const entryMatch = signal.match(/[-\s]*Entry[:\s]+(\d+\.?\d*)/i);
        const tpMatch = signal.match(/[-\s]*TP[:\s]+(\d+\.?\d*)/i);
        const slMatch = signal.match(/[-\s]*SL[:\s]+(\d+\.?\d*)/i);
        const confidenceMatch = signal.match(/Confidence[:\s]+(\d+)%?/i);
        
        if (!entryMatch || !tpMatch || !slMatch) {
            log('warn', `V3 webhook: Missing price data from ${clientIP}`, { 
                signal,
                found: { entry: !!entryMatch, tp: !!tpMatch, sl: !!slMatch }
            });
            return res.status(400).json({ 
                error: 'Invalid Signal Format',
                message: 'Could not extract Entry, TP, or SL prices'
            });
        }
        
        const entry_price = parseFloat(entryMatch[1]);
        const target_price = parseFloat(tpMatch[1]);
        const stop_price = parseFloat(slMatch[1]);
        const confidence = confidenceMatch ? parseFloat(confidenceMatch[1]) / 100 : 0.75;
        
        if (![entry_price,target_price,stop_price].every(p=>Number.isFinite(p)&&p>0) || !Number.isFinite(confidence) || confidence<0 || confidence>1) {
            return res.status(400).json({error:'Invalid Prices or Confidence'});
        }
        // STEP 4: Validate price logic
        if (direction === 'long') {
            if (target_price <= entry_price) {
                return res.status(400).json({ 
                    error: 'Invalid Prices',
                    message: 'LONG signal: TP must be > Entry'
                });
            }
            if (stop_price >= entry_price) {
                return res.status(400).json({ 
                    error: 'Invalid Prices',
                    message: 'LONG signal: SL must be < Entry'
                });
            }
        } else { // short
            if (target_price >= entry_price) {
                return res.status(400).json({ 
                    error: 'Invalid Prices',
                    message: 'SHORT signal: TP must be < Entry'
                });
            }
            if (stop_price <= entry_price) {
                return res.status(400).json({ 
                    error: 'Invalid Prices',
                    message: 'SHORT signal: SL must be > Entry'
                });
            }
        }
        
        // STEP 5: Insert to database
        let client;
        try {
            client = await ssePool.connect();
            
            const query = `
                INSERT INTO comprehensive_trades (
                    asset, direction, entry_price, target_price, stop_price,
                    confidence, signal_type, current_price, created_at
                ) VALUES ($1, $2, $3, $4, $5, $6, 'v3', $3, NOW())
                RETURNING id, created_at
            `;
            
            const values = [asset, direction, entry_price, target_price, stop_price, confidence];
            const result = await client.query(query, values);
            const trade = result.rows[0];
            
            log('info', `V3 signal inserted: ${asset} ${direction} @ ${entry_price}`, {
                trade_id: trade.id,
                target: target_price,
                stop: stop_price,
                confidence: confidence,
                source_ip: clientIP
            });
            
            // STEP 6: Success response
            res.status(200).json({ 
                success: true,
                trade_id: trade.id,
                created_at: trade.created_at,
                message: 'V3 signal processed and inserted to database'
            });
            
        } finally {
            if (client) client.release();
        }
        
    } catch (error) {
        log('error', 'V3 webhook processing error', {
            error: error.message,
            stack: error.stack?.split('\n')[0],
            ip: clientIP
        });
        
        res.status(500).json({ 
            error: 'Internal Server Error',
            message: process.env.NODE_ENV === 'development' ? error.message : 'Failed to process signal'
        });
    }
};
}
