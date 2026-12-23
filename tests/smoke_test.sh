#!/usr/bin/env bash
# Start the whole pipeline, send sales, restart everything and check that no
# data is lost. Needs Docker Compose and a .env file.
set -euo pipefail

SALES_SENT=50

count_sales() {
  docker compose exec -T postgres sh -c \
    'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT count(*) FROM transactions"'
}

wait_for_sales() {
  for _ in $(seq 30); do
    if [ "$(count_sales)" -ge "$1" ]; then return; fi
    sleep 1
  done
  echo "Expected at least $1 sales, found $(count_sales)" >&2
  docker compose logs --tail 50 producer consumer >&2
  exit 1
}

echo "== First start"
docker compose up --build -d
before=$(count_sales)
echo "$before sales after the first start"
[ "$before" -gt 80000 ]

echo "== Sending $SALES_SENT sales through Kafka"
docker compose exec -T producer python -m tastehub.producer --count "$SALES_SENT"
wait_for_sales $((before + SALES_SENT))
before=$(count_sales)

echo "== Full restart"
docker compose down
docker compose up -d
after=$(count_sales)
echo "$before sales before the restart, $after after"
[ "$after" -ge "$before" ]

echo "== Sending $SALES_SENT more sales"
docker compose exec -T producer python -m tastehub.producer --count "$SALES_SENT"
wait_for_sales $((after + SALES_SENT))
echo "Smoke test passed"
