| base | 10,000 | 1,013 | R1_oldest100 | 0.464 | 0.947 | 0.020 | Index Scan skipped_signatures_pending | yes | 42/0 |
| base | 10,000 | 1,013 | R2_count_pending | 0.988 | 2.136 | 0.005 | Index Scan skipped_signatures_pending | yes | 383/0 |
| base | 10,000 | 1,013 | R2b_count_skipped_at_only | 0.234 | 0.623 | 0.004 | Index Only Scan skipped_signatures_pending | yes | 5/0 |
| base | 10,000 | 1,013 | R3_src_net_100 | 0.398 | 0.907 | 0.011 | Index Scan skipped_signatures_pending | yes | 69/0 |
| base | 10,000 | 1,013 | R3b_rare_src_100 | 0.881 | 1.477 | 0.024 | Index Scan skipped_signatures_pending | yes | 383/0 |
| base | 10,000 | 1,013 | R4_mark_reindexed | 0.134 | 0.294 | 0.019 | ModifyTable skipped_signatures > Nested Loop > Index Scan skipped_signatures_signature_source_key | no | 15/0 |
| base | 10,000 | 1,013 | W1_new | 0.151 | 0.435 | 0.021 | ModifyTable skipped_signatures | no | 16/0 |
| base | 10,000 | 1,013 | W10_new | 0.305 | 0.460 | 0.028 | ModifyTable skipped_signatures | no | 132/0 |
| base | 10,000 | 1,013 | W10_dup | 0.188 | 0.280 | 0.020 | ModifyTable skipped_signatures | no | 50/0 |
| base | 10,000 | 1,013 | W10_new_noUQ_ctl | 0.139 | 0.234 | 0.010 | ModifyTable ss_nouq | no | 60/0 |
| base | 100,000 | 10,077 | R1_oldest100 | 0.894 | 1.051 | 0.241 | Index Scan skipped_signatures_pending | yes | 42/0 |
| base | 100,000 | 10,077 | R2_count_pending | 27.979 | 35.810 | 0.006 | Index Scan skipped_signatures_pending | yes | 3767/0 |
| base | 100,000 | 10,077 | R2b_count_skipped_at_only | 10.610 | 26.046 | 0.007 | Index Only Scan skipped_signatures_pending | yes | 30/0 |
| base | 100,000 | 10,077 | R3_src_net_100 | 0.398 | 0.629 | 0.129 | Index Scan skipped_signatures_pending | yes | 69/0 |
| base | 100,000 | 10,077 | R3b_rare_src_100 | 2.835 | 7.918 | 0.035 | Index Scan skipped_signatures_pending | yes | 643/0 |
| base | 100,000 | 10,077 | R4_mark_reindexed | 0.111 | 0.513 | 0.018 | ModifyTable skipped_signatures > Nested Loop > Index Scan skipped_signatures_signature_source_key | no | 15/0 |
| base | 100,000 | 10,077 | W1_new | 0.067 | 0.319 | 0.005 | ModifyTable skipped_signatures | no | 16/0 |
| base | 100,000 | 10,077 | W10_new | 0.318 | 0.478 | 0.030 | ModifyTable skipped_signatures | no | 160/0 |
| base | 100,000 | 10,077 | W10_dup | 0.209 | 0.343 | 0.019 | ModifyTable skipped_signatures | no | 50/0 |
| base | 100,000 | 10,077 | W10_new_noUQ_ctl | 0.176 | 0.202 | 0.019 | ModifyTable ss_nouq | no | 90/0 |
| base | 1,000,000 | 100,454 | R1_oldest100 | 0.354 | 0.558 | 0.075 | Index Scan skipped_signatures_pending | yes | 42/0 |
| base | 1,000,000 | 100,454 | R2_count_pending | 719.501 | 897.659 | 0.005 | Index Scan skipped_signatures_pending | yes | 629/36975 |
| base | 1,000,000 | 100,454 | R2b_count_skipped_at_only | 48.630 | 64.206 | 0.005 | Index Only Scan skipped_signatures_pending | yes | 280/0 |
| base | 1,000,000 | 100,454 | R3_src_net_100 | 0.524 | 1.179 | 0.236 | Index Scan skipped_signatures_pending | yes | 69/0 |
| base | 1,000,000 | 100,454 | R3b_rare_src_100 | 1.481 | 7.177 | 0.168 | Index Scan skipped_signatures_pending | yes | 643/0 |
| base | 1,000,000 | 100,454 | R4_mark_reindexed | 0.178 | 0.355 | 0.021 | ModifyTable skipped_signatures > Nested Loop > Index Scan skipped_signatures_signature_source_key | no | 14/4 |
| base | 1,000,000 | 100,454 | W1_new | 0.153 | 0.247 | 0.012 | ModifyTable skipped_signatures | no | 16/1 |
| base | 1,000,000 | 100,454 | W10_new | 0.533 | 1.220 | 0.019 | ModifyTable skipped_signatures | no | 154/16 |
| base | 1,000,000 | 100,454 | W10_dup | 0.417 | 0.543 | 0.029 | ModifyTable skipped_signatures | no | 40/20 |
| base | 1,000,000 | 100,454 | W10_new_noUQ_ctl | 0.261 | 0.479 | 0.025 | ModifyTable ss_nouq | no | 70/10 |
| base-r5 | 10,000 | 1,013 | R5_exists_limit1 | 0.057 | 0.148 | 0.174 | Index Scan skipped_signatures_pending | yes | 3/0 |
| base-r5 | 100,000 | 10,077 | R5_exists_limit1 | 0.053 | 0.153 | 0.142 | Index Scan skipped_signatures_pending | yes | 3/0 |
| base-r5 | 1,000,000 | 100,454 | R5_exists_limit1 | 0.050 | 0.119 | 0.154 | Index Scan skipped_signatures_pending | yes | 3/0 |
| pend100 | 1,000,000 | 1,000,000 | R1_oldest100 | 0.791 | 1.484 | 0.204 | Index Scan skipped_signatures_pending | yes | 22/0 |
| pend100 | 1,000,000 | 1,000,000 | R2_count_pending | 644.758 | 978.659 | 0.006 | Seq Scan skipped_signatures | no | 2214/36398 |
| pend100 | 1,000,000 | 1,000,000 | R2b_count_skipped_at_only | 389.533 | 440.551 | 0.005 | Seq Scan skipped_signatures | no | 4134/34478 |
| pend100 | 1,000,000 | 1,000,000 | R3_src_net_100 | 0.592 | 1.079 | 0.207 | Index Scan skipped_signatures_pending | yes | 40/0 |
| pend100 | 1,000,000 | 1,000,000 | R3b_rare_src_100 | 0.736 | 1.981 | 0.150 | Index Scan skipped_signatures_pending | yes | 391/0 |
| pend100vac | 1,000,000 | 1,000,000 | R2_count_pending | 723.480 | 1210.928 | 0.006 | Seq Scan skipped_signatures | no | 6310/32302 |
| pend100vac | 1,000,000 | 1,000,000 | R2b_count_skipped_at_only | 284.165 | 510.276 | 0.005 | Index Only Scan skipped_signatures_pending | yes | 34288/0 |
| pend100vac-r5 | 1,000,000 | 1,000,000 | R5_exists_limit1 | 0.045 | 0.088 | 0.138 | Index Scan skipped_signatures_pending | yes | 4/0 |
