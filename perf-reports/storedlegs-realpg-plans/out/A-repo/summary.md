| read | mode | n | exec p50 ms | exec p95 ms | plan p50 ms | buffers hit/read (median) | scans (index used) | heap fetches (max) | rows removed by filter (max) | generic plan runs |
|---|---|---|---|---|---|---|---|---|---|---|
| R1Sp1 | cold | 20 | 4.844 | 5.443 | 1.369 | 76/68 | Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
| R1Sp1 | warm | 20 | 4.149 | 4.453 | 0.014 | 208/0 | Bitmap Index Scan on uq_trades_sig_asset_leg; Index Scan using uq_trades_sig_asset_leg | 0 | 0 | 16/20 |
| R1Sp2 | cold | 20 | 1.257 | 1.543 | 1.300 | 75/0 | Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 1000 | 0/20 |
| R1Sp2 | warm | 20 | 0.974 | 1.485 | 0.009 | 104/0 | Bitmap Index Scan on uq_trades_sig_asset_leg; Index Scan using uq_trades_sig_asset_leg | 0 | 1000 | 16/20 |
| R1Sp3 | cold | 20 | 0.635 | 2.171 | 1.470 | 29/10 | Bitmap Index Scan on trades_pkey; Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
| R1Sp3 | warm | 20 | 0.302 | 0.526 | 0.015 | 104/0 | Bitmap Index Scan on trades_pkey; Bitmap Index Scan on uq_trades_sig_asset_leg; Index Scan using uq_trades_sig_asset_leg | 0 | 1200 | 16/20 |
| R1p1 | cold | 20 | 0.182 | 0.280 | 2.019 | 11/5 | Index Scan using uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
| R1p1 | warm | 20 | 0.040 | 0.057 | 0.008 | 10/0 | Index Scan using uq_trades_sig_asset_leg | 0 | 0 | 16/20 |
| R1p2 | cold | 20 | 0.085 | 0.131 | 1.307 | 8/0 | Index Scan using uq_trades_sig_asset_leg | 0 | 1 | 0/20 |
| R1p2 | warm | 20 | 0.027 | 0.037 | 0.008 | 5/0 | Index Scan using uq_trades_sig_asset_leg | 0 | 1 | 16/20 |
| R2Sp1 | cold | 20 | 6.136 | 9.109 | 1.944 | 673/168 | Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
| R2Sp1 | warm | 20 | 5.370 | 7.431 | 0.200 | 1034/0 | Bitmap Index Scan on uq_trades_sig_asset_leg; Index Scan using uq_trades_sig_asset_leg | 0 | 0 | 16/20 |
| R2p1 | cold | 20 | 2.048 | 2.844 | 1.790 | 588/228 | Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 0 | 0/20 |
| R2p1 | warm | 20 | 1.423 | 1.859 | 0.217 | 964/0 | Bitmap Index Scan on uq_trades_sig_asset_leg; Index Scan using uq_trades_sig_asset_leg | 0 | 0 | 16/20 |
| R2p2 | cold | 20 | 1.195 | 7.150 | 1.673 | 409/0 | Bitmap Index Scan on trades_pkey; Bitmap Index Scan on uq_trades_sig_asset_leg | 0 | 124 | 0/20 |
| R2p2 | warm | 20 | 0.366 | 6.147 | 0.089 | 482/0 | Bitmap Index Scan on trades_pkey; Bitmap Index Scan on uq_trades_sig_asset_leg; Index Scan using uq_trades_sig_asset_leg | 0 | 117 | 16/20 |
| R3hot | cold | 20 | 1.390 | 2.812 | 1.371 | 161/22 | Index Only Scan using idx_trades_position_lookup_cover | 0 | 0 | 0/20 |
| R3hot | warm | 20 | 2.713 | 4.007 | 0.014 | 288/0 | Index Only Scan using idx_trades_position_lookup_cover | 0 | 0 | 16/20 |
| R3med | cold | 20 | 0.204 | 0.271 | 1.676 | 3/6 | Index Only Scan using idx_trades_position_lookup_cover | 0 | 0 | 0/20 |
| R3med | warm | 20 | 0.037 | 0.058 | 0.010 | 6/0 | Index Only Scan using idx_trades_position_lookup_cover | 0 | 0 | 16/20 |
| R3whale_p1 | cold | 20 | 2.574 | 3.598 | 1.335 | 814/37 | Index Only Scan using idx_trades_position_lookup_cover | 0 | 0 | 0/20 |
| R3whale_p1 | warm | 20 | 1.602 | 3.113 | 0.008 | 848/0 | Index Only Scan using idx_trades_position_lookup_cover | 0 | 0 | 16/20 |
| R3whale_p100 | cold | 20 | 38.383 | 42.221 | 1.317 | 83087/3301 | Index Only Scan using idx_trades_position_lookup_cover | 1 | 0 | 0/20 |
| R3whale_p100 | warm | 20 | 19.918 | 22.540 | 0.007 | 86385/0 | Index Only Scan using idx_trades_position_lookup_cover | 1 | 0 | 16/20 |
