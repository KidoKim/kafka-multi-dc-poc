# kafka-multi-dc-poc

Kafka Multi-DC(MirrorMaker 2 양방향) + LGTM 관측 PoC. 로컬(Docker Compose)과 AWS EKS 두 환경. 구성·실행·결과는 README.md.

## 비용·안전 (가장 중요)
- `scripts/eks/up.sh`, `terraform apply`는 AWS 과금을 시작한다(전체 가동 약 $1.9/h). 사용자 확인 없이 실행하지 않는다.
- 측정이 끝나면 `scripts/eks/down.sh`로 삭제하고, README 4장의 잔여 리소스 목록이 모두 0인지 확인한다. Stop hook이 state에 리소스가 남아 있으면 경고한다.
- 공개 저장소용이다. `infra/terraform.tfvars`(공인 IP), tfstate, `.terraform/`, 원본 로그는 커밋하지 않는다. `.githooks/pre-commit`이 막는다.
- AWS 계정 ID, NLB/EKS 엔드포인트, 공인 IP를 문서(README, RESULTS.md)에 적지 않는다.

## 고정값과 이유
- EKS 1.37: 1.31 이하는 지원 종료 또는 연장 지원 요금. 버전을 바꾸기 전 `aws eks describe-cluster-versions`로 확인한다.
- Strimzi 0.47.0(`scripts/eks/common.sh`의 `STRIMZI_VERSION`): Kafka 3.9를 지원하는 마지막 계열. 0.45는 K8s 1.37에서 CrashLoop(fabric8 `emulationMajor` 파싱).
- Helm은 Strimzi 오퍼레이터에만 쓴다. Kafka·MM2·관측 스택·앱은 `k8s/` 매니페스트를 `render`(`__KEY__` 치환)로 적용한다.
- Helm은 CRD를 갱신하지 않으므로 `helm show crds … | kubectl apply --server-side` 선적용 단계를 유지한다.
- EKS 모듈은 클러스터 교체 시 create_before_destroy로 이름이 충돌한다. 교체가 필요하면 대상만 `terraform destroy -target` 후 재적용한다.

## 관례
- 스크립트는 macOS 기본 bash 3.2와 호환되게 쓴다(`declare -A`, `mapfile` 금지).
- kubectl은 항상 `--context dc1` 또는 `--context dc2`로 DC를 지정한다.
- 장시간 측정 로그는 `kubectl logs`가 아니라 Loki로 대조한다(kubelet 10MB 로테이션으로 앞부분이 사라짐).
- Loki `| json`은 필요한 필드만 추출한다(전부 추출하면 order_id·trace_id가 라벨이 되어 시계열 한도 초과).
- 결과는 `results/local/RESULTS.md`, `results/eks/RESULTS.md`에 기록한다. 원본 로그(`*.log`, `*.txt`)는 .gitignore.
- 유실 대조: `python3 scripts/analyze_loss.py <producer.log> <consumer.log> dc1 [orders|dc1.orders]`

## 처음 git init 할 때
```bash
git init && git config core.hooksPath .githooks
```
