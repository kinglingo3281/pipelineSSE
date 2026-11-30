// Prepare broadcast data - strip full enhanced_data to reduce size
export function prepareBroadcastData(trades) {
    if (!Array.isArray(trades)) return trades;
    
    return trades.map(trade => {
        const { enhanced_data, ...tradeWithoutEnhanced } = trade;
        
        // Return trade with essential columns only (enhanced_data stripped)
        // Individual columns (dominant_bias, etc.) are already present from SQL SELECT
        return {
            ...tradeWithoutEnhanced,
            strategy: enhanced_data?.selected_signal?.strategy,
            liquidation_side: enhanced_data?.selected_signal?.liquidation_side,
            entry_mode: enhanced_data?.selected_signal?.entry_mode,
            // Add minimal enhanced_data marker for client detection
            enhanced_data: {
                available: !!enhanced_data,
                has_clusters: !!(enhanced_data?.clusters),
                session_id: enhanced_data?.session_id
            }
        };
    });
}

