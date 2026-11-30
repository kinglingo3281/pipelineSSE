# Public system architecture and verification

```mermaid
flowchart LR
  M[Market data] --> A[SignalPipeline2 analysis]
  A --> T[Directional targets and strategy metadata]
  L[SignalPipeline1 legacy rules] --> S[Signal delivery]
  T --> P[PipelineSSE analysis repository]
  S --> P
  P --> D[(PostgreSQL)]
  D --> C[Indexed trade cache]
  C --> E[HTTP SSE stream]
  E --> U[CryptoTerminal signal state]
  U --> F[Candidate filters and passive validation]
  F --> O[Exchange order builder]
```

The public repositories isolate calculation, transport, persistence and execution boundaries. SignalPipeline2 splits orderbook risk, technical levels, indicators, directional targeting, archive extraction, selection policies and presentation. SignalPipeline1 separates price rules, support/resistance and formatting. PipelineSSE separates ingestion, persistence, cache, access and connection lifecycle. CryptoTerminal separates bot command domains, candidate filters, order math, order payload construction and advanced trading panels.

The cross-repository CI contract uses pinned analytics and terminal revisions. It generates reversal and continuation candidates using the real analysis code, persists them with the real analysis repository against a disposable PostgreSQL 16 schema, reads through the cache, transmits compressed SSE over HTTP, and evaluates the terminal passive validator. It verifies entry and protective prices, strategy metadata and breakout rejection. It does not submit exchange orders.

The load benchmarks exercise actual local HTTP SSE transport with 200 and 1,000 clients. They are not production infrastructure capacity measurements. The isolated order-builder tests use injected market and exchange metadata. Historical model performance requires original timestamped signals and market data; synthetic fixtures verify mechanics, not profitability. Production database migrations, exchange acceptance and production network/proxy performance require their own environment.

Run the CI workflow for the current public verification baseline. For any change to a contract dependency, update the pinned revision in the contract job and rerun it.
