# shellcheck shell=bash
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
K8S="$ROOT/k8s"
STRIMZI_VERSION="0.47.0"   # Kafka 3.9를 지원하는 마지막 계열. 0.45는 K8s 1.37에서 기동 실패(fabric8 버전 응답 파싱)
DCS=(dc1 dc2)

tf() { terraform -chdir="$ROOT/infra" "$@"; }
k()  { local ctx=$1; shift; kubectl --context "$ctx" "$@"; }
peer_of() { [ "$1" = dc1 ] && echo dc2 || echo dc1; }

# render FILE KEY=VALUE... : __KEY__ 자리표시자를 값으로 치환해 stdout으로
render() {
  local file=$1; shift
  local expr=()
  for kv in "$@"; do expr+=(-e "s#__${kv%%=*}__#${kv#*=}#g"); done
  sed "${expr[@]}" "$file"
}

need() {
  for c in "$@"; do command -v "$c" >/dev/null || { echo "필요한 CLI 없음: $c" >&2; exit 1; }; done
}

ensure_ns() { k "$1" create namespace "$2" --dry-run=client -o yaml | k "$1" apply -f - >/dev/null; }

# configmap NAME KEY=FILE... (파일 내용으로 ConfigMap 생성/갱신)
configmap() {
  local ctx=$1 ns=$2 name=$3; shift 3
  local args=()
  for kv in "$@"; do args+=(--from-file="$kv"); done
  k "$ctx" -n "$ns" create configmap "$name" "${args[@]}" --dry-run=client -o yaml | k "$ctx" -n "$ns" apply -f - >/dev/null
}

lb_host() {  # Service의 NLB DNS가 생길 때까지 대기
  local ctx=$1 ns=$2 svc=$3 h=""
  for _ in $(seq 1 60); do
    h=$(k "$ctx" -n "$ns" get svc "$svc" -o jsonpath='{.status.loadBalancer.ingress[0].hostname}' 2>/dev/null || true)
    # DNS가 실제로 조회될 때까지 대기: 조회 전에 Alloy가 뜨면 실패 결과를 들고 재시도만 반복함
    [ -n "$h" ] && [ -n "$(dig +short "$h" 2>/dev/null | head -1)" ] && { echo "$h"; return; }
    sleep 10
  done
  echo "NLB 생성 대기 시간 초과: $ns/$svc" >&2; exit 1
}
