#!/usr/bin/env bash
# Smoke check: MM2 양방향 복제, Mimir 메트릭, Loki 로그, Tempo 크로스-DC 트레이스.
# `docker compose up -d --build` 후 약 2분 뒤 프로젝트 루트에서 실행.
set -u
cd "$(dirname "$0")/.."
fail=0
check() {
  local desc=$1; shift
  if "$@" >/dev/null 2>&1; then echo "PASS  $desc"; else echo "FAIL  $desc"; fail=1; fi
}
topics() { docker compose exec -T "$1" /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list; }
brokers_by_dc() { curl -sfG localhost:9009/prometheus/api/v1/query --data-urlencode 'query=max by (dc) (kafka_brokers)'; }
loki_count() { curl -sfG localhost:3100/loki/api/v1/query --data-urlencode "query=count_over_time({service=\"$1\"} |= \"consumed\" [5m])"; }

check "MM2 dc1->dc2: dc2 has dc1.orders"        bash -c "$(declare -f topics); topics dc2-kafka1 | grep -qx dc1.orders"
check "MM2 dc2->dc1: dc1 has dc2.orders"        bash -c "$(declare -f topics); topics dc1-kafka1 | grep -qx dc2.orders"
check "Mimir: kafka_brokers from dc1 and dc2"   bash -c "$(declare -f brokers_by_dc); r=\$(brokers_by_dc); grep -q '\"dc\":\"dc1\"' <<<\"\$r\" && grep -q '\"dc\":\"dc2\"' <<<\"\$r\""
check "Loki: consumer-dc2 logs ingested"        bash -c "$(declare -f loki_count); loki_count consumer-dc2 | grep -q '\"value\"'"
check "Tempo: one trace spans producer-dc1 -> consumer-dc2 (headers survive MM2)" \
  bash -c "curl -sfG localhost:3200/api/search --data-urlencode 'q={resource.service.name=\"order-producer-dc1\"} && {resource.service.name=\"order-consumer-dc2\"}' | grep -q traceID"

exit $fail
