#!/usr/bin/env bash
# kt.sh DC <kafka CLI> [args...] : 해당 DC의 살아 있는 브로커 파드 안에서 Kafka CLI 실행
source "$(dirname "$0")/common.sh"
dc=$1; tool=$2; shift 2
pod=$(k "$dc" -n kafka get pod -l strimzi.io/pool-name=broker --field-selector=status.phase=Running -o jsonpath='{.items[0].metadata.name}')
k "$dc" -n kafka exec "$pod" -c kafka -- /opt/kafka/bin/$tool --bootstrap-server localhost:9092 "$@"
