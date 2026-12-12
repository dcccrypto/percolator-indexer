# dedup keep-lowest row quality (J-20261212)

Read REPORT.md. Rerun: `./pg.sh start && ./run.sh <migrations dir>` (scratch PG16 /tmp/dkl/pg :55621, ~10 s), then apply the later migrations and run `operator_suspects.sql` (read-only).
