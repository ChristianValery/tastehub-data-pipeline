#!/usr/bin/env bash
# Start the whole pipeline, send sales, restart everything and check that no
# data is lost. Needs Docker Compose and a .env file.
set -euo pipefail

SALES_SENT=50

query() {
  docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$0"' "$1"
}

count_sales() {
  query "SELECT count(*) FROM transactions"
}

# Number of sales in the totals computed by Spark
count_spark_sales() {
  query "SELECT coalesce(sum(number_of_sales), 0) FROM store_totals"
}

# Usage: wait_for <counting function> <minimum>
wait_for() {
  for _ in $(seq 90); do
    if [ "$($1)" -ge "$2" ]; then return; fi
    sleep 1
  done
  echo "$1: expected at least $2, found $($1)" >&2
  docker compose logs --tail 50 producer consumer spark >&2
  exit 1
}

echo "== First start"
docker compose up --build -d
before=$(count_sales)
echo "$before sales after the first start"
[ "$before" -gt 80000 ]

echo "== Sending $SALES_SENT sales through Kafka"
docker compose exec -T producer python -m tastehub.producer --count "$SALES_SENT"
wait_for count_sales $((before + SALES_SENT))
wait_for count_spark_sales "$SALES_SENT"
before=$(count_sales)
spark_before=$(count_spark_sales)

echo "== Full restart"
docker compose down
docker compose up -d
after=$(count_sales)
echo "$before sales before the restart, $after after"
[ "$after" -ge "$before" ]
[ "$(count_spark_sales)" -ge "$spark_before" ]

echo "== Sending $SALES_SENT more sales"
docker compose exec -T producer python -m tastehub.producer --count "$SALES_SENT"
wait_for count_sales $((after + SALES_SENT))
wait_for count_spark_sales $((spark_before + SALES_SENT))

echo "== Dashboard"
# Runs both pages in the container, on the real data
docker compose exec -T dashboard python - <<'EOF'
from streamlit.testing.v1 import AppTest

app = AppTest.from_file("/app/dashboard/streamlit_app.py", default_timeout=60).run()
for page in ["app_pages/history.py", "app_pages/live.py"]:
    app.switch_page(page).run()
    assert not app.exception, app.exception
    values = [metric.value for metric in app.metric]
    print(page, values)
    assert len(values) == 3 and len(app.echarts_chart) == 3
EOF
curl --fail --silent --show-error --retry 10 --retry-all-errors --retry-delay 2 \
  http://localhost:8501/_stcore/health
echo
echo "Smoke test passed"
