#!/usr/bin/env bash
# Validate revision 003 against populated revision 002 in a disposable database.
set -euo pipefail
db() {
    docker compose exec -T db psql -U sentinel -d sentinel -v ON_ERROR_STOP=1 "$@"
}
migrate() {
    docker compose run --rm --no-deps api python -m alembic upgrade "$1"
}

migrate 002
db <<'SQL'
INSERT INTO transactions (id, account, payload, assessment) VALUES
 ('10000000-0000-4000-8000-000000000001', 'A10', '{"amount_paise":123}', '{"score":0}'),
 ('10000000-0000-4000-8000-000000000002', 'A11', '{"amount_paise":456}', '{"score":1}'),
 ('10000000-0000-4000-8000-000000000003', 'A14', '{"amount_paise":789}', '{"score":2}');
INSERT INTO reviews VALUES
 ('20000000-0000-4000-8000-000000000001', '10000000-0000-4000-8000-000000000002', 'confirmed', 'legacy review', '2026-01-01T12:00:00Z');
SQL
migrate head
result=$(db -At -c "
  SELECT (SELECT version_num FROM alembic_version),
         (SELECT sum((payload::jsonb->>'amount_paise')::bigint) FROM transactions),
         (SELECT count(*) FROM reviews WHERE note = 'legacy review'),
         (SELECT count(*) FROM payment_entities WHERE merchant_id IS NULL AND device_id IS NULL),
         (SELECT string_agg(id || ':' || customer_id, ',' ORDER BY id) FROM accounts)")
test "$result" = '003|1368|1|3|A10:C5,A11:C5,A14:C7'
printf 'Verified populated upgrade: %s\n' "$result"
