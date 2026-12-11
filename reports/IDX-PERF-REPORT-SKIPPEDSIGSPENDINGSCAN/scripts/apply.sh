#!/bin/bash
# apply.sh <ver> <db> <migrations dir> <supa|bare> : fresh <db>, Supabase role stub, then EVERY migration in filename
# order (ON_ERROR_STOP per file; a failing file is reported and the run continues).
#   supa: stub with Supabase's ALTER DEFAULT PRIVILEGES (anon/authenticated/service_role get ALL on new tables)
#   bare: roles only, no default privileges (a plain Postgres)
set -uo pipefail
export LC_ALL=C
V=$1; DB=$2; MIG=$3; MODE=${4:-supa}
H=$(cd "$(dirname "$0")" && pwd)
P="/opt/homebrew/opt/postgresql@18/bin/psql -X -q -h 127.0.0.1 -p 596$V -U postgres"
# NB: -v DEFAULTS_ON="--" does NOT comment the line out (psql does not re-lex substituted text), so bare mode
# drops the ALTER DEFAULT PRIVILEGES lines from a copy of the stub instead; checked by the pg_default_acl count below.
STUB=$(mktemp /tmp/ssg-stub.XXXX)
if [ "$MODE" = bare ]; then grep -v '^:DEFAULTS_ON' $H/supabase_stub.sql > $STUB; else cp $H/supabase_stub.sql $STUB; fi
$P -d postgres -c "DROP DATABASE IF EXISTS $DB WITH (FORCE)" -c "CREATE DATABASE $DB" || exit 1
$P -d $DB -v ON_ERROR_STOP=1 -v DBNAME=$DB -v DEFAULTS_ON="" -f $STUB >/dev/null || exit 1
rm -f $STUB
echo "default_acl_entries=$($P -At -d $DB -c 'SELECT count(*) FROM pg_default_acl')"
ok=0; bad=0
for f in "$MIG"/*.sql; do
  b=$(basename $f)
  if out=$($P -d $DB -v ON_ERROR_STOP=1 -f "$f" 2>&1); then ok=$((ok+1)); else bad=$((bad+1)); echo "FAIL $b: $(echo "$out" | grep -m1 ERROR)"; fi
done
echo "applied ok=$ok failed=$bad (mode=$MODE)"
