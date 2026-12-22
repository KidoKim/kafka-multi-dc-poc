#!/usr/bin/env bash
# AWS에 Kafka Multi-DC PoC 전체를 올린다: Terraform(VPC×2, peering, EKS×2, ECR) → Strimzi Kafka → MM2 → LGTM → 앱
source "$(dirname "$0")/common.sh"
need terraform aws kubectl helm docker

echo "== 1. Terraform 프로비저닝 (plan 확인 후 yes 입력)"
[ -f "$ROOT/infra/terraform.tfvars" ] || { echo "infra/terraform.tfvars 가 없습니다. terraform.tfvars.example 을 복사해 admin_cidrs 를 설정하세요." >&2; exit 1; }
tf init -upgrade >/dev/null
tf apply ${AUTO_APPROVE:+-auto-approve}   # AUTO_APPROVE=1 이면 확인 없이 진행
REGION=$(tf output -raw region)
ECR=$(tf output -raw ecr_repository_url)
IMAGE="$ECR:latest"

echo "== 2. kubeconfig (context 이름 = dc1 / dc2)"
for dc in "${DCS[@]}"; do
  aws eks update-kubeconfig --region "$REGION" --name "$(tf output -json cluster_names | python3 -c "import json,sys;print(json.load(sys.stdin)['$dc'])")" --alias "$dc" >/dev/null
done

echo "== 3. 앱 이미지 빌드·push (노드가 x86이라 linux/amd64)"
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "${ECR%%/*}" >/dev/null
docker buildx build --platform linux/amd64 -t "$IMAGE" --push "$ROOT/app"

echo "== 4. Strimzi + Kafka (KRaft isolated: controller 3 / broker 3)"
for dc in "${DCS[@]}"; do
  k "$dc" apply -f "$K8S/kafka/storageclass.yaml" >/dev/null
  ensure_ns "$dc" kafka
  # helm은 기존 CRD를 갱신하지 않으므로 해당 버전 CRD를 먼저 적용
  helm show crds oci://quay.io/strimzi-helm/strimzi-kafka-operator --version "$STRIMZI_VERSION" | k "$dc" apply --server-side --force-conflicts -f - >/dev/null
  helm --kube-context "$dc" upgrade --install strimzi oci://quay.io/strimzi-helm/strimzi-kafka-operator \
    --version "$STRIMZI_VERSION" -n kafka --wait >/dev/null
  render "$K8S/kafka/kafka.yaml" DC="$dc" | k "$dc" -n kafka apply -f -
done
for dc in "${DCS[@]}"; do
  echo "   $dc Kafka Ready 대기 (최대 20분)"
  k "$dc" -n kafka wait "kafka/$dc" --for=condition=Ready --timeout=20m
done

echo "== 5. MirrorMaker 2 (각 DC에서 상대 DC → 자기 DC)"
ext_bootstrap() { k "$1" -n kafka get kafka "$1" -o jsonpath='{.status.listeners[?(@.name=="external")].bootstrapServers}'; }
for dc in "${DCS[@]}"; do
  p=$(peer_of "$dc")
  echo "   $p external bootstrap (NodePort, VPC peering 경유): $(ext_bootstrap "$p")"
  k "$dc" -n kafka apply -f "$K8S/mm2/metrics.yaml" >/dev/null
  render "$K8S/mm2/mm2.yaml" LOCAL="$dc" REMOTE="$p" REMOTE_BOOTSTRAP="$(ext_bootstrap "$p")" | k "$dc" -n kafka apply -f -
done
for dc in "${DCS[@]}"; do
  k "$dc" -n kafka wait "kafkamirrormaker2/from-$(peer_of "$dc")" --for=condition=Ready --timeout=10m
done

echo "== 6. 관찰 백엔드 (DC1: Loki / Mimir / Tempo / Grafana)"
ensure_ns dc1 obs
configmap dc1 obs mimir-config "mimir.yaml=$ROOT/observability/mimir.yaml"
configmap dc1 obs tempo-config "tempo.yaml=$ROOT/observability/tempo.yaml"
configmap dc1 obs grafana-datasources "datasources.yaml=$ROOT/grafana/provisioning/datasources/datasources.yaml"
configmap dc1 obs grafana-dashboard-provider "provider.yaml=$ROOT/grafana/provisioning/dashboards/provider.yaml"
configmap dc1 obs grafana-dashboards "kafka-multidc.json=$ROOT/grafana/dashboards/kafka-multidc.json"
k dc1 -n obs apply -f "$K8S/obs/backends.yaml"
echo "   internal NLB 생성 대기"
MIMIR_NLB=$(lb_host dc1 obs mimir); LOKI_NLB=$(lb_host dc1 obs loki); TEMPO_NLB=$(lb_host dc1 obs tempo)

echo "== 7. Alloy (두 DC, DC2는 DC1 NLB로 전송)"
for dc in "${DCS[@]}"; do
  if [ "$dc" = dc1 ]; then
    M="http://mimir.obs.svc:9009"; L="http://loki.obs.svc:3100"; T="tempo.obs.svc:4317"
  else
    M="http://$MIMIR_NLB:9009"; L="http://$LOKI_NLB:3100"; T="$TEMPO_NLB:4317"
  fi
  ensure_ns "$dc" obs
  render "$K8S/obs/config.alloy" DC="$dc" MIMIR_URL="$M" LOKI_URL="$L" TEMPO_ADDR="$T" > "/tmp/config.alloy.$dc"
  configmap "$dc" obs alloy-config "config.alloy=/tmp/config.alloy.$dc"
  rm -f "/tmp/config.alloy.$dc"
  k "$dc" -n obs apply -f "$K8S/obs/alloy.yaml" >/dev/null
  k "$dc" -n obs rollout restart deploy/alloy >/dev/null   # 설정 변경 반영
done

echo "== 8. 앱 (producer / consumer, DC2에는 failover 컨슈머 replicas=0)"
for dc in "${DCS[@]}"; do
  ensure_ns "$dc" app
  render "$K8S/apps/apps.yaml" DC="$dc" IMAGE="$IMAGE" | k "$dc" -n app apply -f -
done
render "$K8S/apps/failover.yaml" IMAGE="$IMAGE" | k dc2 -n app apply -f -

cat <<MSG

완료. 다음:
  ./scripts/eks/smoke.sh                                   # 복제·메트릭·로그·트레이스 점검
  kubectl --context dc1 -n obs port-forward svc/grafana 3000   # Grafana http://localhost:3000
  ./scripts/eks/down.sh                                    # 끝나면 반드시 삭제 (과금)
MSG
