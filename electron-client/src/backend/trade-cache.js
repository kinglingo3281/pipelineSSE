/** Bounded read models: DB access and refresh lifecycle, independently testable. */
const queries = {
  "recent": "\n            SELECT t.id, t.asset, t.direction, t.entry_price, t.target_price, t.stop_price, \n                   t.confidence, t.signal_type, t.risk_reward, t.file_timestamp, t.created_at,\n                   t.tp_hours, t.sl_hours, t.tp_range, t.sl_range, t.duration_confidence,\n                   t.source_file, t.current_price,\n                   t.dominant_bias, t.risk_assessment, t.long_quality_score, t.short_quality_score,\n                   t.long_cascade_probability, t.short_cascade_probability, t.overall_cascade_probability,\n                   t.directional_strength, t.total_clusters, t.long_cluster_count, t.short_cluster_count,\n                   t.volatility_level, t.trend_direction, t.market_bias,\n                   t.enhanced_data\n            FROM comprehensive_trades t\n            WHERE t.created_at > $1\n            ORDER BY t.created_at DESC\n            LIMIT 500;\n        ",
  "historical": "\n            SELECT \n                t.id, t.asset, t.direction, t.entry_price, t.target_price, t.stop_price,\n                t.current_price, t.confidence, t.risk_reward, t.tp_hours, t.sl_hours,\n                t.tp_range, t.sl_range, t.duration_confidence, t.signal_type,\n                t.source_file, t.file_timestamp, t.created_at,\n                t.dominant_bias, t.risk_assessment, t.long_quality_score, t.short_quality_score,\n                t.long_cascade_probability, t.short_cascade_probability, t.overall_cascade_probability,\n                t.directional_strength, t.total_clusters, t.long_cluster_count, t.short_cluster_count,\n                t.volatility_level, t.trend_direction, t.market_bias,\n                t.enhanced_data\n            FROM comprehensive_trades t\n            WHERE t.created_at <= $1\n            ORDER BY t.created_at DESC\n            LIMIT 2500;\n        ",
  "assets": "\n            SELECT asset, COUNT(*) as trade_count\n            FROM comprehensive_trades\n            GROUP BY asset\n            ORDER BY trade_count DESC;\n        ",
  "market": "\n            SELECT asset, atr_percent, volatility_level, trend_direction, created_at\n            FROM market_context\n            WHERE created_at > NOW() - INTERVAL '2 hours'\n            ORDER BY created_at DESC\n            LIMIT 500;\n        "
};
export function createTradeCache(pool, {clock=Date.now, visibilityMs=600000}={}) {
    const state=Object.fromEntries(Object.keys(queries).map(key=>[key,{data:[],lastUpdate:0,ready:false}]));
    const pending=new Map();
    const indexes={recent:new Map(),historical:new Map()};
    function refresh(name) {
        if (!queries[name]) return Promise.reject(new Error('Unknown cache'));
        if (pending.has(name)) return pending.get(name);
        const task=(async()=>{
            const client=await pool.connect();
            try {
                const params=name==='recent'||name==='historical' ? [new Date(clock()-visibilityMs)] : [];
                const {rows}=await client.query(queries[name],params);
                if (indexes[name]) indexes[name]=new Map(rows.map(row=>[String(row.id),row]));
                Object.assign(state[name],{data:rows,lastUpdate:clock(),ready:true});
                return rows;
            } finally {client.release();}
        })();
        pending.set(name,task);
        task.then(()=>pending.delete(name),()=>pending.delete(name));
        return task;
    }
    function findTrade(id) {
        return indexes.recent.get(String(id)) ?? indexes.historical.get(String(id));
    }
    return {state,refresh,findTrade};
}
