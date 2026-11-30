// Pure SSE Server - Streams all data, no API endpoints
import 'dotenv/config';
import express from 'express';
import rateLimit from 'express-rate-limit';
import { constantTimeEqual, isFreshTimestamp, positiveLimit } from './stream-safety.js';
import { Pool } from 'pg';
import cors from 'cors';
import crypto from 'crypto';
import https from 'https';
import http from 'http';
import fs from 'fs';
import path from 'path';
import { fileURLToPath } from 'url';
import { createFrame, writeFrame, fanout } from './stream-fanout.js';
import { prepareBroadcastData } from './stream-payload.js';
import { createTradeCache } from './trade-cache.js';
import { createStreamAccess } from './stream-access.js';
import { createV3Handler } from './v3-ingestion.js';
// Enhanced data watcher (external to electron-client)
import EnhancedDataWatcher from '../../../enhanced-data-watcher.js';
// Monitoring system
import logger from './monitoring/logger.js';
import MemoryWatchdog from './monitoring/memory-watchdog.js';
import MetricsCollector from './monitoring/metrics-collector.js';
import DashboardServer from './monitoring/dashboard-server.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// Auth configuration
const CLIENT_AUTH_KEY = process.env.SSE_MASTER_KEY || '';
const STREAM_ACCESS_MODE = process.env.SSE_ACCESS_MODE === 'public' ? 'public' : 'legacy';
const AUTH_TIMEOUT = 300000; // 5 minutes

// Configurable resource limits
const MAX_CONNECTIONS_PER_IP = positiveLimit(process.env.MAX_CONNECTIONS_PER_IP, 0);
const MAX_GLOBAL_CONNECTIONS = positiveLimit(process.env.MAX_GLOBAL_CONNECTIONS, 1000);
const MAX_FAILED_ATTEMPTS = positiveLimit(process.env.MAX_FAILED_AUTH_ATTEMPTS, 30);
const FAILED_ATTEMPT_WINDOW = 10000; // 10 seconds

// Startup grace period to prevent old data broadcasts
const SERVER_STARTUP_TIME = Date.now();
const STARTUP_GRACE_PERIOD = 15 * 60 * 1000; // 15 minutes

function isInStartupGracePeriod() {
    return Date.now() - SERVER_STARTUP_TIME < STARTUP_GRACE_PERIOD;
}

// Security tracking
const {failedAttempts,checkFailedAuthLimit,recordFailedAuth,validateAuth}=createStreamAccess({key:CLIENT_AUTH_KEY,timeout:AUTH_TIMEOUT,windowMs:FAILED_ATTEMPT_WINDOW,maxAttempts:MAX_FAILED_ATTEMPTS,log});
const connectionIPs = new WeakMap();

const app = express();
const PORT = process.env.PORT || 8080;

// Separate pools for different operations
const ssePool = new Pool({
    connectionString: process.env.DATABASE_URL || 'postgresql://postgres:password@localhost:5432/sse_dashboard',
    max: 250,                   // Dedicated to SSE operations
    idleTimeoutMillis: 30000,
    connectionTimeoutMillis: 10000,
    acquireTimeoutMillis: 60000,
    allowExitOnIdle: true
});

const fileProcessingPool = new Pool({
    connectionString: process.env.DATABASE_URL || 'postgresql://postgres:password@localhost:5432/sse_dashboard',
    max: 150,                    // Dedicated to file processing
    idleTimeoutMillis: 60000,   // Longer idle time for file operations
    connectionTimeoutMillis: 60000,
    acquireTimeoutMillis: 120000, // Longer acquire timeout
    allowExitOnIdle: true
});

// Legacy pool reference for backward compatibility (points to ssePool)
const pool = ssePool;

// Prevent unhandled pool errors from crashing the process
ssePool.on('error', (err) => {
    log('error', 'SSE PG pool error', { error: err?.message });
});
fileProcessingPool.on('error', (err) => {
    log('error', 'FileProcessing PG pool error', { error: err?.message });
});

// Initialize Enhanced Data Watcher with dedicated pool
let dataWatcher = null;
try {
    dataWatcher = new EnhancedDataWatcher(
        fileProcessingPool,  // Use dedicated pool instead of shared
        process.env.VISUALIZATIONS_DIR || './data/visualizations/'
    );
    // Start watching for enhanced analysis files
    dataWatcher.start();
    log('info', 'EnhancedDataWatcher started');
} catch (err) {
    log('warn', 'EnhancedDataWatcher failed to initialize', { error: err?.message });
}

// Certificate pinning middleware for production
function validateCertificatePin(req, res, next) {
    if (process.env.NODE_ENV === 'production' && process.env.CERT_FINGERPRINT) {
        const clientCert = req.connection.getPeerCertificate();
        if (clientCert && clientCert.fingerprint256) {
            const clientFingerprint = clientCert.fingerprint256.replace(/:/g, '').toLowerCase();
            if (clientFingerprint !== process.env.CERT_FINGERPRINT.toLowerCase()) {
                log('warn', 'Certificate pinning validation failed', {
                    expected: process.env.CERT_FINGERPRINT,
                    received: clientFingerprint,
                    ip: req.ip
                });
                return res.status(403).json({ error: 'Certificate validation failed' });
            }
        }
    }
    next();
}

// Enhanced CORS configuration for ngrok
const corsOptions = {
    origin: function (origin, callback) {
        const allowedOrigins = process.env.CORS_ORIGIN ? process.env.CORS_ORIGIN.split(',') : [];
        
        // Allow requests with no origin (like mobile apps or curl requests)
        if (!origin) return callback(null, true);
        
        // Check for exact matches or ngrok patterns
        const isAllowed = allowedOrigins.some(allowed => {
            if (allowed.includes('*')) {
                // Handle wildcard patterns like https://*.ngrok.io
                const pattern = allowed.replace(/\*/g, '.*');
                const regex = new RegExp(`^${pattern}$`);
                return regex.test(origin);
            }
            return allowed === origin;
        });
        
        if (isAllowed) {
            callback(null, true);
        } else {
            log('warn', 'CORS blocked origin:', origin);
            callback(new Error('Not allowed by CORS'));
        }
    },
    credentials: true,
    methods: ['GET', 'POST', 'OPTIONS'],
    allowedHeaders: ['Content-Type', 'Authorization', 'X-Requested-With']
};

// Middleware
app.use(cors(corsOptions));
app.use(express.static('public'));

// Security headers (minimal for API/stream server)
app.use((req, res, next) => {
    // Prevent MIME type sniffing - important for JSON endpoints
    res.setHeader('X-Content-Type-Options', 'nosniff');
    
    // Control referrer information leakage
    res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
    
    next();
});

// Enable JSON body parsing for webhook
app.use(express.json());
// Apply certificate pinning middleware to all routes
app.use(validateCertificatePin);
// Mount admin dashboard routes
app.use(DashboardServer.getRouter());

// Client tracking maps
const sseConnections = new Map(); // Active SSE connections
const clientsNeedingInitialData = new Set(); // Clients waiting for initial historical data batch

// Logging utility (legacy wrapper for backward compatibility)
function log(level, message, data = null) {
    if (data) {
        logger[level](message, data);
    } else {
        logger[level](message);
    }
}

// Shared framing and bounded backpressure handling are independently load-tested.
const streamWriteOptions = {
    timeoutMs: positiveLimit(process.env.SSE_DRAIN_TIMEOUT_MS, 5000),
    maxBufferedBytes: positiveLimit(process.env.SSE_MAX_BUFFERED_BYTES, 2 * 1024 * 1024),
};
function dropStream(clientId, res, error) {
    if (sseConnections.get(clientId) !== res) return;
    if (error) MetricsCollector.recordError(error, 'broadcast');
    res.destroy();
}
async function broadcastToAllAsync(type, data) {
    if (!sseConnections.size) return;
    const start = Date.now();
    const frame = createFrame(type, data, true);
    const result = await fanout(Array.from(sseConnections.entries()), frame, {
        ...streamWriteOptions, onFailure: dropStream,
    });
    MetricsCollector.recordBroadcast(Date.now() - start, result.sent, Buffer.byteLength(frame));
    if (result.sent) log('info', `Broadcasted ${type} to ${result.sent} clients (${result.failed} failed)`);
}
async function broadcastToClientsAsync(clientIds, type, data) {
    const clients = clientIds.map(id => [id, sseConnections.get(id)]).filter(([, res]) => res);
    if (!clients.length) return 0;
    const result = await fanout(clients, createFrame(type, data, true), {
        ...streamWriteOptions, onFailure: dropStream,
    });
    return result.sent;
}
function sendToClient(clientId, type, data) {
    const res = sseConnections.get(clientId);
    if (res) void writeFrame(res, createFrame(type, data, false), streamWriteOptions)
        .catch(error => dropStream(clientId, res, error));
}

// Time-based pagination cache system
const cache = createTradeCache(ssePool);
const {recent: recentTradesCache,historical: historicalTradesCache,assets: assetsCache,market: marketContextCache}=cache.state;
const updateRecentTradesCache=()=>cache.refresh('recent');
const updateHistoricalTradesCache=()=>cache.refresh('historical');
const updateAssetsCache=()=>cache.refresh('assets');
const updateMarketContextCache=()=>cache.refresh('market');

// Cache configuration - Enhanced responsiveness with randomized intervals
function getRandomCacheInterval(base, variance = 0.3) {
    const min = base * (1 - variance);
    const max = base * (1 + variance);
    return Math.floor(Math.random() * (max - min + 1)) + min;
}

const RECENT_REFRESH_BASE = 2500;         // 2.5 seconds base (1.75-3.25s range)
const HISTORICAL_REFRESH_INTERVAL = 300000; // 5 minutes  
const ASSETS_REFRESH_INTERVAL = 60000;    // 1 minute
const MARKET_REFRESH_INTERVAL = 120000;   // 2 minutes
const VISIBILITY_THRESHOLD = 600000;      // 10 minutes

// Database connection test function
async function testDatabaseConnection() {
    let client;
    try {
        client = await ssePool.connect();
        
        // Test basic connection
        await client.query('SELECT 1');
        
        // Test if comprehensive_trades table exists
        const tableCheck = await client.query(`
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_schema = 'public' 
                AND table_name = 'comprehensive_trades'
            );
        `);
        
        if (!tableCheck.rows[0].exists) {
            throw new Error('comprehensive_trades table does not exist');
        }
        
        // Test if market_context table exists
        const marketTableCheck = await client.query(`
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_schema = 'public' 
                AND table_name = 'market_context'
            );
        `);
        
        if (!marketTableCheck.rows[0].exists) {
            log('warn', 'market_context table does not exist - market context cache will be disabled');
        }
        
        log('info', 'Database connection test successful');
        return true;
        
    } catch (error) {
        MetricsCollector.recordError(error, 'database');
        log('error', 'Database connection test failed', {
            message: error.message,
            code: error.code,
            detail: error.detail,
            hint: error.hint
        });
        return false;
    } finally {
        if (client) client.release();
    }
}

// Enhanced cache update with retry logic
async function updateCacheWithRetry(updateFunction, cacheName, maxRetries = 3) {
    for (let attempt = 1; attempt <= maxRetries; attempt++) {
        try {
            await updateFunction();
            return; // Success, exit retry loop
        } catch (error) {
            MetricsCollector.recordError(error, 'cache-retry');
            log('warn', `Cache update attempt ${attempt}/${maxRetries} failed for ${cacheName}`, {
                message: error.message,
                code: error.code,
                stack: error.stack?.split('\n')[0]
            });
            
            if (attempt === maxRetries) {
                log('error', `All ${maxRetries} attempts failed for ${cacheName} cache update - cache will be stale`);
                return; // Give up after max retries, don't crash
            }
            
            // Wait before retry (exponential backoff)
            const delay = Math.min(1000 * Math.pow(2, attempt - 1), 10000);
            await new Promise(resolve => setTimeout(resolve, delay));
        }
    }
}

// Async batch broadcast initial data to waiting clients (called every 2 seconds)
async function broadcastInitialDataToWaiting() {
    if (clientsNeedingInitialData.size === 0) return;
    
    // CRITICAL FIX: Don't send empty data - wait for cache to be populated
    if (!historicalTradesCache.ready) {
        log('warn', `Skipping initial data broadcast - cache not yet populated (${clientsNeedingInitialData.size} clients waiting)`);
        return; // Keep clients in queue, will retry in 2 seconds
    }
    
    const clients = Array.from(clientsNeedingInitialData);
    for (const id of clients) clientsNeedingInitialData.delete(id);
    log('info', `Broadcasting initial data to ${clients.length} waiting clients`);
    
    // Prepare lightweight broadcast data (strip full enhanced_data)
    const lightweightTrades = prepareBroadcastData(historicalTradesCache.data);
    
    // Broadcast historical trades with compression and backpressure
    const sentTrades = await broadcastToClientsAsync(clients, 'all-trades', lightweightTrades);
    
    // Broadcast assets
    await broadcastToClientsAsync(clients, 'all-assets', assetsCache.data);
    
    // Broadcast market context
    await broadcastToClientsAsync(clients, 'market-context', marketContextCache.data);
    
    // Clear the set - all clients have received initial data
    // Clients arriving during this broadcast remain queued.
    
    log('info', `Initial data sent: ${historicalTradesCache.data.length} trades (lightweight), ${assetsCache.data.length} assets to ${sentTrades} clients (compressed)`);
}

// Async broadcast new trades to all connected clients (called every 30 seconds)
async function broadcastNewTrades() {
    // Skip broadcasts during startup grace period to prevent old data spam
    if (isInStartupGracePeriod()) {
        log('debug', 'Skipping new trades broadcast (startup grace period)');
        return;
    }
    
    if (sseConnections.size === 0) return;
    
    // Prepare lightweight broadcast data (strip full enhanced_data)
    const lightweightTrades = prepareBroadcastData(recentTradesCache.data);
    
    await broadcastToAllAsync('new-trades', {
        trades: lightweightTrades,
        newCount: recentTradesCache.data.length,
        lastUpdate: recentTradesCache.lastUpdate
    });
}
// Async broadcast heartbeat to all connected clients (called every 30 seconds)
async function broadcastHeartbeat() {
    if (sseConnections.size === 0) return;
    
    await broadcastToAllAsync('heartbeat', {
        activeConnections: sseConnections.size,
        timestamp: new Date().toISOString(),
        startupMode: isInStartupGracePeriod() // Inform clients server is warming up
    });
}

// REST API REMOVED - Pure SSE architecture only
// Pagination now handled via cached data in SSE streams

// Get trade details with clusters
async function streamTradeDetails(clientId, tradeId) {
    let client;
    try {
        log('info', `Streaming trade details for ${tradeId} to client ${clientId}`);
        
        client = await ssePool.connect();
        
        const tradeQuery = `
            SELECT 
                t.*,
                t.enhanced_data
            FROM comprehensive_trades t
            WHERE t.id = $1
        `;
        
        const result = await client.query(tradeQuery, [tradeId]);
        
        if (result.rows.length > 0) {
            sendToClient(clientId, 'trade-details', result.rows[0]);
        } else {
            sendToClient(clientId, 'error', { message: 'Trade not found' });
        }
        
    } catch (error) {
        log('error', 'Failed to get trade details', error.message);
        sendToClient(clientId, 'error', { message: 'Failed to load trade details', error: error.message });
    } finally {
        if (client) client.release();
    }
}

function checkConnectionLimits(ip) {
    // Production: Enforce limits on ALL IPs (no exemptions)
    // Only allow localhost exemption in development mode
    const isDevelopment = process.env.NODE_ENV === 'development';
    const isLocalhost = ip === '127.0.0.1' || ip === '::1' || ip === '::ffff:127.0.0.1';
    const shouldExempt = isDevelopment && isLocalhost;
    
    // Count current connections per IP
    let ipConnections = 0;
    for (const [clientId, res] of sseConnections) {
        if (connectionIPs.get(res) === ip) {
            ipConnections++;
        }
    }
    
    // Per-IP limiting is optional because a tunnel or proxy can collapse client IPs.
    if (MAX_CONNECTIONS_PER_IP > 0 && !shouldExempt && ipConnections >= MAX_CONNECTIONS_PER_IP) {
        return { allowed: false, reason: 'IP connection limit reached' };
    }
    if (sseConnections.size >= MAX_GLOBAL_CONNECTIONS) {
        return { allowed: false, reason: 'Server capacity reached' };
    }
    
    return { allowed: true };
}


app.post('/api/v3-signal', createV3Handler({ssePool,log}));

// Advanced request validation middleware
function validateRequestFingerprint(req, res, next) {
    // Skip validation for OPTIONS (CORS preflight) requests
    if (req.method === 'OPTIONS') {
        return next();
    }
    
    const userAgent = req.get('User-Agent') || '';
    const acceptHeader = req.get('Accept') || '';
    
    // Block obvious automated tools and scrapers (but allow Electron clients and browsers)
    const blockedPatterns = [
        /curl/i, /wget/i, /python/i, /postman/i, /insomnia/i,
        /bot/i, /crawler/i, /spider/i, /scraper/i
    ];
    
    // Allow legitimate clients: Electron or browsers (Mozilla/Chrome)
    const isElectronClient = userAgent.includes('electron-client') || userAgent.includes('Electron');
    const isBrowser = userAgent.includes('Mozilla') || userAgent.includes('Chrome') || userAgent.includes('Safari');
    
    if (blockedPatterns.some(pattern => pattern.test(userAgent)) && !isElectronClient && !isBrowser) {
        log('warn', 'Blocked automated tool request', { userAgent, ip: req.ip });
        return res.status(403).json({ error: 'Access denied' });
    }
    
    // Only require SSE headers for actual EventSource connections (not regular HTTP requests)
    // Browsers automatically set this for EventSource
    if (!acceptHeader.includes('text/event-stream') && !acceptHeader.includes('*/*')) {
        log('warn', 'Invalid Accept header for SSE', { accept: acceptHeader, ip: req.ip });
        return res.status(400).json({ error: 'Invalid request format' });
    }
    
    next();
}

// Color pattern decoder for stream routing
function decodeStreamPattern() {
    const colorMatrix = [0x65, 0x76, 0x65, 0x6e, 0x74, 0x73];
    const result = String.fromCharCode(...colorMatrix);
    return result;
}

const STREAM_PATH = decodeStreamPattern();
const readLimiter = rateLimit({ windowMs: 60000, max: positiveLimit(process.env.SSE_READ_REQUESTS_PER_MINUTE, 300), standardHeaders: true, legacyHeaders: false });

// SSE endpoint with obfuscated authentication
app.get(`/${STREAM_PATH}`, readLimiter, validateRequestFingerprint, (req, res) => {
    const { a, t, c } = req.query;
    const clientIP = req.ip || req.connection.remoteAddress || req.socket.remoteAddress;
    
    // Check failed auth rate limit
    if (!checkFailedAuthLimit(clientIP)) {
        log('warn', `IP ${clientIP} blocked due to too many failed attempts`);
        res.status(429).json({ error: 'Too many failed authentication attempts. Try again later.' });
        return;
    }
    
    // Check connection limits
    const connectionCheck = checkConnectionLimits(clientIP);
    if (!connectionCheck.allowed) {
        log('warn', `Connection rejected for ${clientIP}: ${connectionCheck.reason}`);
        res.status(429).json({ error: connectionCheck.reason });
        return;
    }
    
    // Public mode exposes only the shared analytical stream; server limits still apply.
    // Legacy mode is an optional compatibility gate, not wallet authentication.
    let clientId;
    if (STREAM_ACCESS_MODE === 'public') {
        clientId = crypto.randomUUID();
    } else {
        if (!CLIENT_AUTH_KEY || CLIENT_AUTH_KEY === 'change_me_in_production') {
            return res.status(503).json({ error: 'Stream gate not configured' });
        }
        let auth, timestamp;
        try {
            if (![a, t, c].every(value => typeof value === 'string' && value.length <= 512)) {
                throw new Error('Invalid parameter');
            }
            auth = atob(a);
            timestamp = Number(atob(t));
            clientId = atob(c);
        } catch {
            recordFailedAuth(clientIP);
            return res.status(401).json({ error: 'Invalid authentication format' });
        }
        if (!clientId || clientId.length > 128 || !validateAuth(auth, timestamp, clientId)) {
            recordFailedAuth(clientIP);
            return res.status(401).json({ error: 'Authentication failed' });
        }
        if (sseConnections.has(clientId)) {
            return res.status(409).json({ error: 'Connection already active' });
        }
    }

    // Set SSE headers with better keep-alive
    res.writeHead(200, {
        'Content-Type': 'text/event-stream',
        'Cache-Control': 'no-cache',
        'Connection': 'keep-alive',
        'X-Accel-Buffering': 'no' // Disable nginx buffering
    });
    
    // Send initial keep-alive
    res.write(': keep-alive\n\n');

    // Store connection
    sseConnections.set(clientId, res);
    connectionIPs.set(res, clientIP);
    log('info', `SSE client connected: ${clientId} from ${clientIP}`);
    
    // Track connection metrics
    MetricsCollector.recordConnection(clientId, clientIP);

    // Send initial connection confirmation
    sendToClient(clientId, 'connected', { clientId, message: 'SSE connection established' });
    
    // Mark client as needing initial data (will be sent in next 1s batch)
    clientsNeedingInitialData.add(clientId);
    log('info', `Client ${clientId} added to initial data queue (queue size: ${clientsNeedingInitialData.size})`);

    // Handle client disconnect
    res.once('close', () => {
        // An older response must not remove a newer connection with the same ID.
        if (sseConnections.get(clientId) !== res) return;
        // Remove from waiting queue if still there
        if (clientsNeedingInitialData.has(clientId)) {
            clientsNeedingInitialData.delete(clientId);
            log('info', `Removed ${clientId} from initial data queue on disconnect`);
        }
        
        // Remove from active connections
        sseConnections.delete(clientId);
        MetricsCollector.recordDisconnection(clientId);
        log('info', `SSE client disconnected: ${clientId}`);
    });
});

// Enhanced data endpoint - fetches from cache (no DB query)
app.get('/trade/:id/enhanced', readLimiter, async (req, res) => {
    try {
        const tradeId = req.params.id; // Keep as string (could be UUID or integer)
        
        if (!tradeId) {
            return res.status(400).json({ error: 'Invalid trade ID' });
        }
        
        const trade = cache.findTrade(tradeId);
        if (!trade) {
            log('warn', `Trade ${tradeId} not found in cache (searched ${recentTradesCache.data.length + historicalTradesCache.data.length} trades)`);
            return res.status(404).json({ error: 'Trade not found in cache' });
        }
        
        // Return full enhanced_data from cache
        const enhancedData = trade.enhanced_data || {};
        
        res.json({
            success: true,
            data: {
                clusters: enhancedData.clusters || {},
                summary: enhancedData.summary || {},
                session_id: enhancedData.session_id
            }
        });
        
        log('debug', `Served enhanced data for trade ${tradeId} from cache`);
        
    } catch (error) {
        MetricsCollector.recordError(error, 'api');
        log('error', `Failed to serve enhanced data: ${error.message}`);
        res.status(500).json({ 
            error: 'Internal server error',
            message: error.message 
        });
    }
});

// Simple command endpoint for trade details
app.get('/trade/:id', readLimiter, (req, res) => {
    const { id } = req.params;
    const clientId = req.query.client;
    
    if (clientId && sseConnections.has(clientId)) {
        streamTradeDetails(clientId, id);
        res.json({ status: 'streaming' });
    } else {
        res.status(400).json({ error: 'Invalid client ID' });
    }
});

// Health check
app.get('/health', async (req, res) => {
    let client;
    try {
        client = await ssePool.connect();
        await client.query('SELECT 1');
        
        res.json({
            status: 'healthy',
            timestamp: new Date().toISOString(),
            activeConnections: sseConnections.size
        });
    } catch (error) {
        res.status(500).json({
            status: 'unhealthy',
            error: 'Database health check failed'
        });
    } finally {
        if (client) client.release();
    }
});

// Certificate fingerprint for pinning (production security)
const CERT_FINGERPRINT = process.env.CERT_FINGERPRINT || null;

// HTTPS Configuration with certificate pinning
function getHttpsOptions() {
    const certPath = path.join(__dirname, 'certs', 'server.crt');
    const keyPath = path.join(__dirname, 'certs', 'server.key');
    
    try {
        if (fs.existsSync(certPath) && fs.existsSync(keyPath)) {
            const cert = fs.readFileSync(certPath);
            const key = fs.readFileSync(keyPath);
            
            // Calculate certificate fingerprint for pinning
            const certFingerprint = crypto.createHash('sha256').update(cert).digest('hex');
            log('info', `Certificate fingerprint: ${certFingerprint}`);
            
            return {
                key: key,
                cert: cert,
                // Enhanced security options
                secureProtocol: 'TLSv1_2_method',
                honorCipherOrder: true,
                ciphers: [
                    'ECDHE-RSA-AES128-GCM-SHA256',
                    'ECDHE-RSA-AES256-GCM-SHA384',
                    'ECDHE-RSA-AES128-SHA256',
                    'ECDHE-RSA-AES256-SHA384'
                ].join(':'),
                // Certificate validation callback
                requestCert: false,
                rejectUnauthorized: false
            };
        }
    } catch (error) {
        log('warn', 'HTTPS certificates not found, falling back to HTTP', error.message);
    }
    return null;
}


// Start server with HTTPS support and HTTP fallback
const httpsOptions = getHttpsOptions();
let server;

if (httpsOptions && process.env.NODE_ENV === 'production') {
    server = https.createServer(httpsOptions, app);
    server.listen(PORT, () => {
        log('info', `Secure SSE Server (HTTPS) started on port ${PORT}`);
        log('info', 'Available endpoints:', {
            sse: `https://localhost:${PORT}/events`,
            ui: `https://localhost:${PORT}/trades.html`,
            health: `https://localhost:${PORT}/health`
        });
        initializeCacheSystem();
    });
} else {
    server = http.createServer(app);
    server.listen(PORT, () => {
        log('info', `SSE Server (HTTP) started on port ${PORT}`);
        log('info', 'Available endpoints:', {
            sse: `http://localhost:${PORT}/events`,
            ui: `http://localhost:${PORT}/trades.html`,
            health: `http://localhost:${PORT}/health`
        });
        if (process.env.NODE_ENV === 'production') {
            log('warn', 'Running in production mode without HTTPS - consider adding SSL certificates');
        }
        
        // Initialize cache system after server starts
        initializeCacheSystem();
    });
}

// Initialize cache update timers
async function initializeCacheSystem() {
    log('info', 'Starting time-based cache system...');
    
    // Test database connection first
    const dbConnected = await testDatabaseConnection();
    if (!dbConnected) {
        log('error', 'Database connection failed - cache system will retry periodically');
        // Still start the cache system but with longer intervals
        setTimeout(() => initializeCacheSystem(), 30000); // Retry in 30 seconds
        return;
    }
    
    // Start cache update timers with randomized intervals and retry logic
    function scheduleRandomRecentUpdate() {
        setTimeout(async () => {
            await updateCacheWithRetry(updateRecentTradesCache, 'recent-trades');
            scheduleRandomRecentUpdate(); // Schedule next random update
        }, getRandomCacheInterval(RECENT_REFRESH_BASE));
    }
    scheduleRandomRecentUpdate();
    
    setInterval(() => updateCacheWithRetry(updateHistoricalTradesCache, 'historical-trades'), HISTORICAL_REFRESH_INTERVAL);
    setInterval(() => updateCacheWithRetry(updateAssetsCache, 'assets'), ASSETS_REFRESH_INTERVAL);
    setInterval(() => updateCacheWithRetry(updateMarketContextCache, 'market-context'), MARKET_REFRESH_INTERVAL);
    
    // Run database cleanup every 12 hours
    setInterval(runDatabaseCleanup, 12 * 60 * 60 * 1000);
    
    // CRITICAL FIX: Clean up memory maps every hour to prevent leaks
    setInterval(() => {
        const now = Date.now();
        
        // Clean failedAttempts Map
        for (const [ip, attempts] of failedAttempts.entries()) {
            const recent = attempts.filter(time => now - time < FAILED_ATTEMPT_WINDOW);
            if (recent.length === 0) {
                failedAttempts.delete(ip);
            } else {
                failedAttempts.set(ip, recent);
            }
        }
        
        log('info', `Memory cleanup: failedAttempts=${failedAttempts.size}, sseConnections=${sseConnections.size}`);
    }, 60 * 60 * 1000); // Every hour
    
    // Initial cache population with retry logic
    updateCacheWithRetry(updateRecentTradesCache, 'recent-trades');
    updateCacheWithRetry(updateHistoricalTradesCache, 'historical-trades');
    updateCacheWithRetry(updateAssetsCache, 'assets');
    updateCacheWithRetry(updateMarketContextCache, 'market-context');
    
    // Start broadcast timers (pure batch architecture with compression + backpressure)
    setInterval(broadcastInitialDataToWaiting, 2000);      // Every 2s - batch initial data to waiting clients (with backpressure)
    setInterval(broadcastNewTrades, 30000);                 // Every 30s - broadcast new trades to all (compressed) - OPTIMIZED FOR SCALE
    setInterval(broadcastHeartbeat, 30000);                 // Every 30s - broadcast heartbeat to all (compressed)
    
    // Start memory watchdog
    MemoryWatchdog.start();
    
    log('info', 'Cache system, broadcast timers, and monitoring initialized');
    
    // Log when grace period completes
    setTimeout(() => {
        log('info', '✅ Startup grace period completed - new trade broadcasts enabled');
    }, STARTUP_GRACE_PERIOD);
}

// Database cleanup function
async function runDatabaseCleanup() {
    let client;
    try {
        client = await ssePool.connect();
        
        log('info', 'Running database cleanup...');
        
        // Clean up old comprehensive_trades (10+ days old)
        const tradesResult = await client.query('SELECT cleanup_old_comprehensive_trades(10)');
        const tradesDeleted = tradesResult.rows[0].cleanup_old_comprehensive_trades;
        
        // Clean up old analysis_sessions (30+ days old) 
        const analysisResult = await client.query('SELECT cleanup_old_analysis_data(30)');
        const analysisDeleted = analysisResult.rows[0].cleanup_old_analysis_data;
        
        log('info', `Database cleanup complete: ${tradesDeleted} trades deleted, ${analysisDeleted} analysis sessions deleted`);
        
    } catch (error) {
        log('error', 'Database cleanup failed', error.message);
    } finally {
        if (client) client.release();
    }
}

// Global error handlers to prevent crashes
process.on('uncaughtException', (error) => {
    log('error', 'Uncaught Exception - Server continuing', {
        message: error.message,
        stack: error.stack?.split('\n').slice(0, 3).join('\n')
    });
    // Don't exit - keep server running
});

process.on('unhandledRejection', (reason, promise) => {
    log('error', 'Unhandled Promise Rejection - Server continuing', {
        reason: reason?.message || reason,
        stack: reason?.stack?.split('\n').slice(0, 3).join('\n')
    });
    // Don't exit - keep server running
});

// Graceful shutdown
process.on('SIGINT', () => {
    log('info', 'Shutting down SSE server...');
    
    // Stop data watcher (disabled)
    // dataWatcher.stop();
    
    sseConnections.forEach((res, clientId) => {
        try {
            sendToClient(clientId, 'server-shutdown', { message: 'Server is shutting down' });
            res.end();
        } catch (error) {
            // Ignore errors during shutdown
        }
    });
    
    server.close(() => {
        pool.end(() => {
            log('info', 'Database pool closed');
            process.exit(0);
        });
    });
});
