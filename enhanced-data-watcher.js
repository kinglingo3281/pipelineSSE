import chokidar from 'chokidar';
import fs from 'fs';
import path from 'path';
import { Pool } from 'pg';
import { AnalysisRepository } from './analysis-repository.js';

class EnhancedDataWatcher extends AnalysisRepository {
    constructor(dbPool, watchDirectory) {
        super();
        this.pool = dbPool;
        this.watchDirectory = watchDirectory;
        this.filePattern = /^([A-Z]+)_enhanced_analysis_(\d{8}_\d{6})\.json$/;
        this.watcher = null;
        this.processing = new Set(); // Track files being processed
        this.stats = {
            filesProcessed: 0,
            errors: 0,
            totalProcessingTime: 0
        };
        
        // Add connection error handling
        this.pool.on('error', (err) => {
            console.error('[Enhanced Data Watcher] Pool error:', err);
        });
    }

    start() {
        console.log(`[Enhanced Data Watcher] Starting on: ${this.watchDirectory}`);
        
        this.watcher = chokidar.watch(this.watchDirectory, {
            ignored: /^\./, // ignore dotfiles
            persistent: true,
            ignoreInitial: true,  // Process existing files on startup
            awaitWriteFinish: {
                stabilityThreshold: 2000,
                pollInterval: 100
            }
        });

        this.watcher
            .on('add', (filePath) => this.handleFileAdd(filePath))
            .on('change', (filePath) => this.handleFileChange(filePath))
            .on('error', (error) => console.error('[Enhanced Data Watcher] Error:', error))
            .on('ready', () => {
                console.log('[Enhanced Data Watcher] Ready for changes');
                // Process existing files in batches after watcher is ready
                this.processExistingFilesBatched();
            });

        // Log stats every 5 minutes
        this.statsTimer = setInterval(() => this.logStats(), 5 * 60 * 1000);
    }

    async processExistingFilesBatched() {
        try {
            console.log('[Enhanced Data Watcher] Starting batched processing of existing files...');
            
            const files = fs.readdirSync(this.watchDirectory)
                .filter(file => this.filePattern.test(file))
                .map(file => path.join(this.watchDirectory, file));
            
            console.log(`[Enhanced Data Watcher] Found ${files.length} existing files to process`);
            
            const batchSize = 25; // Process 25 files at a time
            const delayBetweenBatches = 500; // 0.5 second delay between batches
            
            for (let i = 0; i < files.length; i += batchSize) {
                const batch = files.slice(i, i + batchSize);
                // console.log(`[Enhanced Data Watcher] Processing batch ${Math.floor(i/batchSize) + 1}/${Math.ceil(files.length/batchSize)} (${batch.length} files)`);
                
                // Process batch in parallel
                await Promise.all(batch.map(filePath => {
                    const filename = path.basename(filePath);
                    const fileInfo = this.parseFilename(filename);
                    if (fileInfo) {
                        return this.processFile(filePath, fileInfo);
                    } else {
                        // console.log(`[Enhanced Data Watcher] Skipping invalid filename: ${filename}`);
                        return Promise.resolve();
                    }
                }));
                
                // Delay between batches to prevent overwhelming the database
                if (i + batchSize < files.length) {
                    await new Promise(resolve => setTimeout(resolve, delayBetweenBatches));
                }
            }
            
            // console.log('[Enhanced Data Watcher] Completed batched processing of existing files');
        } catch (error) {
            console.error('[Enhanced Data Watcher] Error in batched processing:', error);
        }
    }

    stop() {
        clearInterval(this.statsTimer);
        if (this.watcher) {
            this.watcher.close();
            // console.log('[Enhanced Data Watcher] Stopped');
        }
    }

    logStats() {
        // console.log(`[Enhanced Data Watcher] Stats: ${this.stats.filesProcessed} files processed, ${this.stats.errors} errors, avg time: ${Math.round(this.stats.totalProcessingTime / Math.max(this.stats.filesProcessed, 1))}ms`);
    }

    async handleFileAdd(filePath) {
        const filename = path.basename(filePath);
        const fileInfo = this.parseFilename(filename);
        
        // Skip files older than 5 minutes (prevents processing old files on startup)
        if (!fileInfo) return;
        const fileAge = Date.now() - fileInfo.datetime.getTime();
        if (fileAge > 300000) {  // 5 minutes = 300,000ms
            return;
        }
        
        if (fileInfo && !this.processing.has(filePath)) {
            console.log(`[Enhanced Data Watcher] New file detected: ${filename}`);
            await this.processFile(filePath, fileInfo);
        }
    }

    async handleFileChange(filePath) {
        const filename = path.basename(filePath);
        const fileInfo = this.parseFilename(filename);
        
        // Skip files older than 5 minutes (prevents reprocessing old files)
        if (!fileInfo) return;
        const fileAge = Date.now() - fileInfo.datetime.getTime();
        if (fileAge > 300000) {  // 5 minutes = 300,000ms
            return;
        }
        
        if (fileInfo && !this.processing.has(filePath)) {
            // console.log(`[Enhanced Data Watcher] File updated: ${filename}`);
            await this.processFile(filePath, fileInfo);
        }
    }

    parseFilename(filename) {
        const match = filename.match(this.filePattern);
        if (match) {
            const timestampStr = match[2];
            const year = timestampStr.substring(0, 4);
            const month = timestampStr.substring(4, 6);
            const day = timestampStr.substring(6, 8);
            const hour = timestampStr.substring(9, 11);
            const minute = timestampStr.substring(11, 13);
            const second = timestampStr.substring(13, 15);
            
            return {
                asset: match[1],
                timestamp: timestampStr,
                datetime: new Date(`${year}-${month}-${day}T${hour}:${minute}:${second}Z`),
                filename: filename
            };
        }
        return null;
    }

    async processFile(filePath, fileInfo) {
        this.processing.add(filePath);
        const startTime = Date.now();
        
        try {
            // console.log(`[Enhanced Data Watcher] Processing ${fileInfo.asset} analysis from ${fileInfo.datetime.toISOString()}`);
            
            // Read and validate file
            const fileStats = fs.statSync(filePath);
            const jsonData = JSON.parse(fs.readFileSync(filePath, 'utf8'));
            
            // Validate basic structure
            if (!this.validateJsonStructure(jsonData)) {
                throw new Error('Invalid JSON structure');
            }
            
            // Process data into database
            const sessionId = await this.insertEnhancedData(jsonData, fileInfo, filePath, fileStats.size);
            
            const processingTime = Date.now() - startTime;
            this.stats.totalProcessingTime += processingTime;
            
            console.log(`[Enhanced Data Watcher] Successfully processed ${fileInfo.asset} (session: ${sessionId.substring(0, 8)}...) in ${processingTime}ms`);
            
        } catch (error) {
            this.stats.errors++;
            console.error(`[Enhanced Data Watcher] Error processing ${filePath}:`, error.message);
            console.error('Stack trace:', error.stack);
        } finally {
            this.processing.delete(filePath);
        }
    }
    validateJsonStructure(data) {
        // Basic validation of required fields
        return data && 
               typeof data.current_price === 'number' &&
               data.clusters &&
               (data.clusters.long_clusters || data.clusters.short_clusters);
    }

    async insertEnhancedData(data, fileInfo, filePath, fileSize) {
        let client;
        const startTime = Date.now();
        
        try {
            client = await this.pool.connect();
            
            // Add connection timeout and retry logic
            await client.query('SELECT 1');
            
            await client.query('BEGIN');
            
            // NEW: Insert into comprehensive_trades table (contains EVERYTHING)
            await this.insertComprehensiveTrades(client, data, fileInfo, filePath);
            
            // LEGACY: Keep minimal legacy tables for backward compatibility only
            const sessionId = await this.insertAnalysisSession(client, data, fileInfo, filePath);
            
            // Count clusters for stats only
            let clusterStats = { clustersProcessed: 0, positionsProcessed: 0 };
            if (data.clusters) {
                const longClusters = data.clusters.long_clusters || [];
                const shortClusters = data.clusters.short_clusters || [];
                clusterStats.clustersProcessed = longClusters.length + shortClusters.length;
                longClusters.forEach(cluster => clusterStats.positionsProcessed += cluster.positions?.length || 0);
                shortClusters.forEach(cluster => clusterStats.positionsProcessed += cluster.positions?.length || 0);
                // console.log(`Processed ${clusterStats.clustersProcessed} clusters, ${clusterStats.positionsProcessed} positions`);
            }
            
            // Insert processing stats
            const stats = {
                clusters_processed: clusterStats.clustersProcessed,
                positions_processed: clusterStats.positionsProcessed,
                processing_time_ms: Date.now() - startTime,
                file_size_bytes: fs.statSync(filePath).size
            };
            await this.insertProcessingStats(client, sessionId, stats);
            
            await client.query('COMMIT');
            return sessionId;
            
        } catch (error) {
            if (client) {
                try {
                    await client.query('ROLLBACK');
                } catch (rollbackError) {
                    console.error('Rollback failed:', rollbackError.message);
                }
            }
            throw error;
        } finally {
            if (client) client.release();
        }
    }


}

export default EnhancedDataWatcher;
