#!/usr/bin/env bash
# EKS 버전 smoke 테스트 (로컬 scripts/smoke.sh 와 같은 5가지 확인)
source "$(dirname "$0")/common.sh"
need kubectl
set +e   # 실패해도 나머지 점검 계속
fail=0
report() { if [ "$2" = 0 ]; then echo "PASS  $1"; else echo "FAIL  $1"; fail=1; fi; }

topics() {  # $1 = dc
  local pod
  pod=$(k "$1" -n kafka get pod -l strimzi.io/pool-name=broker -o jsonpath='{.items[0].metadata.name}')
  k "$1" -n kafka exec "$pod" -c kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
}
pf() {  # pf SVC LOCAL REMOTE : DC1 obs 서비스로 port-forward (임시 curl 파드는 출력이 잘려 사용하지 않음)
  k dc1 -n obs port-forward "svc/$1" "$2:$3" >/dev/null 2>&1 &
  PF+=($!)
}
PF=()
pf mimir 19009 9009; pf loki 13100 3100; pf tempo 13200 3200
trap 'kill "${PF[@]}" 2>/dev/null' EXIT
sleep 4
curl_dc1() {  # curl_dc1 http://svc:port/path ... → localhost 포트로 변환
  local url=$1; shift
  url=${url/http:\/\/mimir:9009/http://localhost:19009}; url=${url/http:\/\/loki:3100/http://localhost:13100}; url=${url/http:\/\/tempo:3200/http://localhost:13200}
  curl -s -G "$url" "$@"
}

topics dc2 | grep -qx dc1.orders; report "MM2 dc1->dc2: dc2 has dc1.orders" $?
topics dc1 | grep -qx dc2.orders; report "MM2 dc2->dc1: dc1 has dc2.orders" $?

out=$(curl_dc1 http://mimir:9009/prometheus/api/v1/query --data-urlencode 'query=count by (dc) (kafka_brokers)')
echo "$out" | grep -q '"dc":"dc1"' && echo "$out" | grep -q '"dc":"dc2"'; report "Mimir: kafka_brokers from dc1 and dc2" $?

curl_dc1 http://loki:3100/loki/api/v1/query --data-urlencode 'query=count_over_time({service="consumer-dc2"}[5m])' \
  | grep -q '"result":\[{'; report "Loki: consumer-dc2 logs ingested (DC2 Alloy -> DC1 NLB)" $?

curl_dc1 http://tempo:3200/api/search \
  --data-urlencode 'q={resource.service.name="order-producer-dc1"} && {resource.service.name="order-consumer-dc2"}' \
  | grep -q '"traceID"'; report "Tempo: one trace spans producer-dc1 -> consumer-dc2" $?

exit $fail
