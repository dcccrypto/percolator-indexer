| read | mode | n | exec p50 ms | exec p95 ms | plan p50 ms | buffers hit/read (median) | scans (index used) | heap fetches (max) | rows removed by filter (max) | generic plan runs |
|---|---|---|---|---|---|---|---|---|---|---|
| B_R3hot | warm | 20 | 5.479 | 16.362 | 0.008 | 7948/0 | Bitmap Index Scan on idx_trades_slab; Bitmap Index Scan on idx_trades_trader_created | 0 | 8926 | 16/20 |
| B_R3med | warm | 20 | 0.091 | 0.122 | 0.130 | 77/0 | Bitmap Index Scan on idx_trades_trader_created | 0 | 83 | 0/20 |
| B_R3whale_p1 | warm | 20 | 106.614 | 121.141 | 0.009 | 78207/0 | Bitmap Index Scan on idx_trades_slab; Bitmap Index Scan on idx_trades_trader_created | 0 | 0 | 16/20 |
| B_R3whale_p100 | warm | 20 | 482.538 | 597.956 | 0.019 | 78207/1703 | Bitmap Index Scan on idx_trades_slab; Bitmap Index Scan on idx_trades_trader_created | 0 | 0 | 16/20 |
