# Onecable testing strategy

Onecable is realtime infrastructure, not a UI framework. Required CI covers Rust unit tests, protocol WebSocket integration, real Rails RPC, real Redis/Valkey delivery, signed Turbo stream payloads and the official Action Cable JavaScript client under Node.js. Use explicit fixture headers in Node and do not claim real browser cookie semantics. Keep the Dashboard for manual demonstrations only. No browser driver, DOM rendering suite, screenshot artifact or npm dependency in required CI.

Prioritize load and reliability: connection churn, slow consumers, bounded queue overflow, reconnect storms, RPC timeouts, broker outage, authorization isolation, exact delivery counts and full-system CPU/RSS/latency. Compare native Action Cable, AnyCable OSS and Onecable with the same Rails fixture, limits and workloads. Browser smoke can be added separately if a specific browser interoperability defect warrants it; it is not a required release gate today.
