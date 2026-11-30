-- Disposable test schema for the public contract only. Not a production migration.
CREATE TEMP TABLE comprehensive_trades (
 id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 asset text, direction text, entry_price double precision, target_price double precision,
 stop_price double precision,current_price double precision,confidence double precision,risk_reward double precision,
 signal_type text,tp_hours double precision,sl_hours double precision,tp_range text,sl_range text,duration_confidence double precision,
 enhanced_data jsonb,
 total_clusters integer,total_positions integer,long_cluster_count integer,short_cluster_count integer,
 dominant_bias text,dominant_cascade_direction text,risk_assessment text,range_consistency double precision,directional_strength double precision,
 long_imbalance double precision,short_imbalance double precision,long_quality_score double precision,short_quality_score double precision,
 long_cascade_probability double precision,short_cascade_probability double precision,overall_cascade_probability double precision,
 volatility_level text,volatility_percentile double precision,atr_percent double precision,recent_range_percent double precision,
 trend_direction text,trend_strength double precision,trend_in_trend boolean,ema_alignment text,
 market_bias text,market_bias_strength double precision,price_in_range text,
 support_levels jsonb,resistance_levels jsonb,closest_support double precision,closest_resistance double precision,
 volatility_regime_classification text,volatility_regime_ratio double precision,regime_changed boolean,
 long_target_count integer,short_target_count integer,long_average_probability double precision,short_average_probability double precision,
 long_average_risk_reward double precision,short_average_risk_reward double precision,long_average_confidence double precision,short_average_confidence double precision,
 is_ta_based boolean,priority_score double precision,has_orderbook_data boolean,bid_liquidity_count integer,ask_liquidity_count integer,
 source_file text,file_timestamp timestamptz,analysis_timestamp timestamptz,created_at timestamptz DEFAULT NOW()
);
