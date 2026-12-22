#!/usr/bin/env bash
# 전체 삭제. NLB와 EBS(PVC)는 Kubernetes가 만든 리소스라 먼저 지워야 VPC/EKS 삭제가 막히지 않는다.
source "$(dirname "$0")/common.sh"
need terraform kubectl helm

for dc in "${DCS[@]}"; do
  if k "$dc" get ns >/dev/null 2>&1; then
    echo "== $dc: 앱·관찰 스택 삭제 (Service 삭제 시 NLB도 정리될 때까지 대기)"
    k "$dc" delete ns app obs --ignore-not-found --wait=true
    echo "== $dc: MM2 / Kafka 삭제 (deleteClaim=true → EBS 볼륨 삭제)"
    k "$dc" -n kafka delete kafkamirrormaker2 --all --wait=true || true
    k "$dc" -n kafka delete kafka --all --wait=true || true
    k "$dc" -n kafka delete kafkanodepool --all --wait=true || true
    for _ in $(seq 1 30); do [ -z "$(k "$dc" -n kafka get pvc -o name 2>/dev/null)" ] && break; sleep 10; done
    helm --kube-context "$dc" uninstall strimzi -n kafka || true
  fi
done

echo "== Terraform destroy (확인 후 yes 입력)"
tf destroy ${AUTO_APPROVE:+-auto-approve}   # AUTO_APPROVE=1 이면 확인 없이 진행
