| read | mode | n | exec p50 ms | exec p95 ms | plan p50 ms | buffers hit/read (median) | scans (index used) | heap fetches (max) | rows removed by filter (max) | generic plan runs |
|---|---|---|---|---|---|---|---|---|---|---|
| R1p1 | cold | 20 | 0.256 | 0.479 | 2.529 | 15/1 | Index Scan using uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
| R2Sp1 | cold | 20 | 7.541 | 10.630 | 2.207 | 791/51 | Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
| R2p1 | cold | 20 | 2.894 | 3.908 | 2.260 | 811/5 | Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
