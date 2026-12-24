#!/usr/bin/env bash
# Send one day of sales through Kafka, wait for the consumer and Spark, then export
# the database. Needs the pipeline running without its producer.
set -euo pipefail

query() {
  docker compose exec -T postgres sh -c 'psql -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "$0"' "$1"
}

# The history stops yesterday: the recorded day is today, in Brussels
day=$(TZ=Europe/Brussels date +%F)
before=$(query "SELECT count(*) FROM transactions")
docker compose run --rm -T producer python -m tastehub.producer --day "$day"

# The totals of Spark must reach those of the individual sales
stored="SELECT count(*), sum(total_amount) FROM transactions
        WHERE (timestamp AT TIME ZONE 'Europe/Brussels')::date = '$day'"
for _ in $(seq 90); do
  sleep 2
  sales=$(query "$stored")
  totals=$(query "SELECT sum(number_of_sales), sum(amount) FROM store_totals")
  products=$(query "SELECT sum(amount) FROM product_totals")
  echo "sales: $sales, Spark: $totals, by product: $products"
  if [ "$sales" = "$totals" ] && [ "${sales#*|}" = "$products" ] \
      && [ "$sales" = "${previous:-}" ]; then break; fi
  previous=$sales
done
[ "$sales" = "$totals" ] && [ "${sales#*|}" = "$products" ]
[ "$(query "SELECT count(*) FROM transactions")" -eq $((before + ${sales%|*})) ]

python -m dashboard.sample
cat dashboard/sample_data/figures.json
ls -l dashboard/sample_data
