# Kafka Multi-DC Active-Active + LGTM Observability PoC

두 데이터센터(DC)의 Kafka 클러스터를 **MirrorMaker 2로 양방향 복제(Active-Active)** 하고,
**LGTM(Loki · Grafana · Tempo · Mimir) + Grafana Alloy**로 메트릭·로그·트레이스를 통합 관측하는 PoC.

같은 설계를 두 환경에서 실행하고 장애 시나리오를 실측했다.

| 환경 | 구성 | 결과 |
|---|---|---|
| 로컬 (Docker Compose) | 단일 호스트, DC별 KRaft combined 3노드, dedicated MM2 | [`results/local/RESULTS.md`](results/local/RESULTS.md) |
| AWS EKS | VPC 2개 = DC 2개, EKS 1.37 × 2, Strimzi KRaft isolated, Connect 기반 MM2 | [`results/eks/RESULTS.md`](results/eks/RESULTS.md) |

## 목차
1. [아키텍처](#1-아키텍처)
2. [개발 환경 세팅](#2-개발-환경-세팅)
3. [로컬 실행 (Docker Compose)](#3-로컬-실행-docker-compose)
4. [AWS EKS 실행](#4-aws-eks-실행)
5. [장애 시나리오](#5-장애-시나리오)
6. [관측 포인트](#6-관측-포인트)
7. [결과 요약](#7-결과-요약)
8. [EKS 배포 기록](#8-eks-배포-기록-2026-12-21)
9. [한계와 다음 단계](#9-한계와-다음-단계)

## 저장소 구조

```
app/                 producer / consumer (Python, confluent-kafka, OpenTelemetry)
docker-compose.yml   로컬 환경 전체 (Kafka 2 DC, MM2, LGTM, Alloy, 앱)
mm2/ observability/ grafana/   로컬용 MM2 설정, Alloy·백엔드 설정, 대시보드
infra/               Terraform: VPC 2개 + VPC peering + EKS 2개 + ECR
k8s/kafka/           Strimzi Kafka 3.9 KRaft isolated (controller 3 / broker 3, rack=AZ), orders 토픽, gp3 StorageClass
k8s/mm2/             KafkaMirrorMaker2 (각 DC에서 상대 → 자기 DC, autoRestart), MM2 JMX 지표 규칙
k8s/apps/            producer / consumer, DC2 failover 컨슈머(replicas 0)
k8s/obs/             DC1: Loki·Mimir·Tempo(internal NLB)·Grafana / 두 DC: Alloy
scripts/smoke.sh     로컬 점검
scripts/eks/         up.sh(전체 구축) · smoke.sh(점검) · down.sh(전체 삭제) · kt.sh(브로커 Pod에서 Kafka CLI)
scripts/analyze_loss.py   order_id 단위 유실·중복 대조
results/local/       로컬 실측 결과
results/eks/         EKS 실측 결과 (원본 로그는 .gitignore)
eks-architecture.svg  EKS 아키텍처 그림
```

## 1. 아키텍처

### 로컬

```
          DC1 (KRaft x3)                              DC2 (KRaft x3)
 producer-dc1 ─▶ orders ──┐                ┌── orders ◀─ producer-dc2
                          │  MirrorMaker 2 │
 consumer-dc1 ◀─ dc2.orders ◀──────────────┘
              ◀─ orders   └──────────────▶ dc1.orders ─▶ consumer-dc2
                                                orders ─▶ consumer-dc2

 kafka-exporter-dc1/dc2 ─┐
 all container stdout ───┼─▶ Alloy ─▶ Mimir (metrics) / Loki (logs) / Tempo (traces) ─▶ Grafana
 OTLP traces (apps) ─────┘
```

### AWS EKS

![EKS 아키텍처](eks-architecture.svg)

### 공통 설정

| 항목 | 설정 | 의도 |
|---|---|---|
| 클러스터 | 로컬: DC별 KRaft 3노드(broker+controller 겸임) / EKS: controller 3 + broker 3 분리, rack=AZ | ZooKeeper 없는 운영 형태, 컨트롤러 쿼럼(과반) 실험 |
| 토픽 | `orders` 6 partitions, RF=3, `min.insync.replicas=2` | 브로커 1대 장애 허용, 2대 장애 시 쓰기 거부 |
| 프로듀서 | `acks=all`, `enable.idempotence=true`, fatal 오류 시 미확인 메시지 재전송 | 유실·중복 없는 쓰기 |
| 복제 | MM2 `DefaultReplicationPolicy` → `dc1.orders`, `dc2.orders` | 원격 토픽 prefix로 복제 루프 방지 |
| 오프셋 | `emit.checkpoints` + `sync.group.offsets` | DC 장애 시 컨슈머 그룹 failover 지점 확보 |
| 컨슈머 | 패턴 `^(dc[12]\.)?orders$` 구독 | 로컬 + 원격 복제본을 함께 처리하는 AA 집계 패턴 |
| 트레이싱 | W3C trace context를 Kafka 헤더로 전파 | MM2가 헤더를 복사하므로 **DC를 넘어 하나의 트레이스로 연결** |

### 로컬과 EKS의 차이

- **DC 간 연결:** Kafka external 리스너(NodePort, 노드 InternalIP 광고) + VPC peering. 노드 보안그룹은 상대 VPC CIDR에만 NodePort 대역을 연다.
- **MM2:** 로컬은 dedicated 프로세스 1개가 양방향을 담당. EKS는 DC마다 Connect 기반 MM2 1개(상대 → 자기 DC)를 두고 Strimzi autoRestart를 켠다. 원격 쓰기보다 원격 읽기가 실패에 덜 민감하다는 권장에 따라 대상 DC 쪽에 배치했다.
- **관측:** Docker 소켓 대신 Kubernetes API로 로그 수집(`app` 네임스페이스), Strimzi kafka-exporter와 MM2 JMX(9404)를 스크랩. 백엔드 저장소는 emptyDir(세션 단위).
- **간소화:** VPC당 NAT Gateway 1개, Terraform state 로컬 저장(1인 테스트용).

## 2. 개발 환경 세팅

macOS(Apple Silicon) 기준. 버전은 실측 때 사용한 것이며, 최소 버전은 괄호에 적었다.

### 필요한 도구

| 도구 | 용도 | 사용 버전 (최소) | 설치 (Homebrew) |
|---|---|---|---|
| Docker Desktop + buildx | 로컬 환경, EKS용 이미지 빌드(linux/amd64) | 29.x | `brew install --cask docker` |
| Python | 유실 대조 스크립트, up.sh 내부 JSON 파싱 | 3.9 (3.9) | macOS 기본 또는 `brew install python` |
| Terraform | VPC·EKS·ECR 프로비저닝 | 1.17 (1.5) | `brew tap hashicorp/tap && brew install hashicorp/tap/terraform` |
| AWS CLI v2 | 인증, kubeconfig, ECR 로그인 | 2.44 (2.x) | `brew install awscli` |
| kubectl | 클러스터 조작 | 1.36 (EKS 버전 ±1) | `brew install kubernetes-cli` |
| Helm | Strimzi 오퍼레이터 설치(OCI 차트) | 4.3 (3.8, OCI 지원) | `brew install helm` |
| dig | NLB DNS 전파 확인 (up.sh) | macOS 기본 | Linux: `dnsutils` / `bind-utils` |

설치 확인:

```bash
docker version && docker buildx version
terraform version
aws --version
kubectl version --client
helm version --short
python3 --version
```

로컬 환경만 실행할 때는 Docker와 Python만 있으면 된다. 나머지는 AWS EKS 실행에 필요하다.

### Docker 리소스

로컬 환경은 Kafka 브로커 6대(각 512MB 힙), MM2, LGTM을 한 호스트에서 띄운다. Docker Desktop → Settings → Resources에서 **메모리 6GB 이상**을 할당한다.

### AWS 계정과 자격 증명

1. 자격 증명 설정: `aws configure` 또는 `aws sso login --profile <프로필>`
   - 필요한 권한: VPC, EC2, EKS, IAM(역할 생성), ECR, ELB, KMS, CloudWatch Logs
2. 확인: `aws sts get-caller-identity`
3. 비용 알림: AWS Budgets에 월 예산 알림을 걸어 둔다. 전체 구성 가동 시 약 $1.9/h(서울, 세전)이다.

### Terraform 변수

```bash
cp infra/terraform.tfvars.example infra/terraform.tfvars
curl -s https://checkip.amazonaws.com        # 본인 공인 IP 확인
# infra/terraform.tfvars 의 admin_cidrs 에 "<공인 IP>/32" 기입 (EKS API 접근을 이 IP로 제한)
```

| 변수 | 기본값 | 설명 |
|---|---|---|
| `admin_cidrs` | (필수) | EKS API에 접근할 CIDR 목록 |
| `region` | `ap-northeast-2` | 리전 |
| `kubernetes_version` | `1.37` | EKS 버전. 지원 목록은 `aws eks describe-cluster-versions`로 확인 |
| `node_instance_types` | `["m6i.xlarge"]` | 노드 타입 |
| `node_count` | `3` | DC당 노드 수 (AZ 3곳에 1대씩) |

`terraform.tfvars`와 state 파일은 `.gitignore`에 포함되어 있다.

### kubeconfig와 Helm

- `scripts/eks/up.sh`가 `aws eks update-kubeconfig`로 컨텍스트 **`dc1`, `dc2`** 를 만든다. 이후 모든 명령은 `kubectl --context dc1 …` 형태로 DC를 지정한다.
- Strimzi는 OCI 차트(`oci://quay.io/strimzi-helm/strimzi-kafka-operator`)라 `helm repo add`가 필요 없다. 버전은 `scripts/eks/common.sh`의 `STRIMZI_VERSION`(0.47.0)으로 고정한다.
- Helm은 기존 CRD를 갱신하지 않으므로, up.sh가 `helm show crds … | kubectl apply --server-side`로 CRD를 먼저 적용한다.
- 오퍼레이터(서드파티)만 Helm으로 설치하고, Kafka·MM2·관측 스택·앱은 `k8s/`의 매니페스트를 `render`(자리표시자 치환)로 DC별 값을 넣어 적용한다.

## 3. 로컬 실행 (Docker Compose)

```bash
docker compose up -d --build
# 약 2분 후
./scripts/smoke.sh          # 복제 / 메트릭 / 로그 / 크로스-DC 트레이스 점검
open http://localhost:3000  # Grafana → Dashboards → "Kafka Multi-DC (Active-Active)"
docker compose down         # 전체 초기화 (볼륨 없음)
```

자주 쓰는 명령:

```bash
K="docker compose exec -T dc1-kafka1 /opt/kafka/bin"
$K/kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic orders     # 리더/ISR
$K/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --all-groups
$K/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status     # KRaft 쿼럼
```

## 4. AWS EKS 실행

```bash
./scripts/eks/up.sh            # 또는 AUTO_APPROVE=1 ./scripts/eks/up.sh (약 30~40분)
./scripts/eks/smoke.sh         # MM2 양방향 · Mimir · Loki(DC2→DC1 NLB) · Tempo 크로스 DC 트레이스
./scripts/eks/kt.sh dc1 kafka-topics.sh --list        # 브로커 Pod 안에서 Kafka CLI
kubectl --context dc1 -n obs port-forward svc/grafana 3000
AUTO_APPROVE=1 ./scripts/eks/down.sh                  # 끝나면 반드시 삭제
```

`up.sh` 단계: Terraform apply → kubeconfig(dc1/dc2) → 앱 이미지 빌드·ECR push → Strimzi + Kafka → MM2 → 관측 백엔드(DC1) → Alloy(두 DC) → 앱

`down.sh` 단계: 네임스페이스 삭제(app·obs, NLB 삭제 대기) → MM2·Kafka·노드 풀 삭제(EBS 삭제) → Strimzi 제거 → `terraform destroy`

- 공인 IP가 바뀌면 `terraform.tfvars`만 고쳐 `terraform -chdir=infra apply` (EKS 접근 대역만 갱신)
- 삭제 후 잔여 리소스 확인: EKS, EC2, ELB/NLB, EBS, NAT, EIP, VPC, peering, ECR, ENI, IAM 역할, `/aws/eks` 로그 그룹. EKS 모듈이 만든 KMS 키는 "삭제 대기"로 남았다가 자동 삭제된다(대기 중 과금 없음).

### 비용·보안 가드레일
- 세션 단위로 띄우고 끝나면 `down.sh` (상시 운영하지 않음)
- Kafka·Grafana는 외부에 공개하지 않음: internal NLB, `kubectl port-forward`로 접근
- 앱 이미지와 Terraform에 자격 증명을 넣지 않음 (EBS CSI는 Pod Identity 사용)

## 5. 장애 시나리오

각 실험은 **가설 → 실행 → 관측(Grafana) → 결과 → 회고** 순서로 기록한다.
유실 대조: `python3 scripts/analyze_loss.py <producer.log> <consumer.log> dc1 [orders|dc1.orders]`

### 로컬 명령

**1. 브로커 1대 장애: 가용성 유지**
```bash
docker compose stop dc1-kafka3
```
- 관측: URP 증가, `Min ISR` 3→2, 리더 재선출. 프로듀서 에러 없음(ISR 2 ≥ min.insync 2).
- 복구: `docker compose start dc1-kafka3` → ISR 복귀 시간 측정.

**2. 브로커 2대 장애: 일관성 우선(쓰기 거부)**
```bash
docker compose stop dc1-kafka2 dc1-kafka3
```
- 관측: 프로듀서 `NOT_ENOUGH_REPLICAS`/timeout 에러가 Loki "Errors" 패널에 표시. 컨트롤러 쿼럼(3중 1) 상실로 메타데이터 변경 불가.
- 논점: `acks=all + min.insync=2`는 가용성보다 **유실 방지**를 선택한 설정. `unclean.leader.election`을 켜지 않는 이유.

**3. 컨슈머 지연: Lag 관측과 회복**
```bash
docker compose stop consumer-dc2 && sleep 60 && docker compose start consumer-dc2
```
- 관측: `Consumer lag` 증가 후 소진 시간, Loki E2E latency p99 변화.

**4. DC1 전체 장애: Failover (오프셋 번역)**
```bash
docker compose stop producer-dc1 consumer-dc1          # DC1 앱 먼저 종료 (최종 커밋 오프셋 확정)
sleep 20                                                # 체크포인트 동기화 대기 (interval 10s)
docker compose exec -T dc2-kafka1 /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 --describe --group order-processor-dc1   # 번역된 오프셋 확인
docker compose stop dc1-kafka1 dc1-kafka2 dc1-kafka3
docker compose --profile failover up -d consumer-failover   # DC2에서 dc1.orders를 이어서 처리
```
- 관측: DC2 프로듀서/컨슈머는 영향 없음. `MM2 replication backlog` 정지. failover 컨슈머가 처음부터가 아닌 **번역된 오프셋부터** 재개하는지, 중복 처리 건수(order_id 기준)는 얼마인지.
- 논점: 체크포인트 주기만큼 **중복 가능(at-least-once)** → 컨슈머 멱등성 필요. 복제 지연만큼 **미복제 데이터는 DC1 복구 전까지 접근 불가(RPO > 0)**.

**5. Failback**
```bash
docker compose --profile failover stop consumer-failover
docker compose start dc1-kafka1 dc1-kafka2 dc1-kafka3 producer-dc1 consumer-dc1
```
- 관측: MM2 자동 재개, backlog 소진 시간. 장애 중 DC2에서 처리한 위치와 DC1 그룹 오프셋 정합성.

### EKS 시나리오

1~5는 로컬과 같은 시나리오를 EKS 방식으로 실행했고(명령은 [`results/eks/RESULTS.md`](results/eks/RESULTS.md)), 6~11은 다음 측정 후보다.

| # | 시나리오 | 방법 | 측정 | 로컬과 비교할 점 | 상태 |
|---|---|---|---|---|---|
| 1 | 브로커 Pod 1개 삭제 | `kubectl delete pod` | 프로듀서 실패, ISR 복귀 시간 | Pod 재스케줄 + EBS 재연결 시간 | 완료 |
| 2 | 브로커 2개 중단 | 오퍼레이터 0으로 축소 후 broker Pod 2개 삭제 | ack 유실 0 여부, fatal 재전송 | 로컬 수정 사항이 실제 네트워크에서도 유지되는지 | 완료 |
| 3 | 컨슈머 중단 | replicas 0 → 1 | lag 적재·소진 시간 | | 완료 |
| 4 | DC1 전체 장애 | 오퍼레이터 0 + DC1 Kafka Pod 강제 종료 | failover 시간, RPO, 중복 | RTT가 생겨 RPO > 0이 나오는지 | 완료 |
| 5 | Failback | 오퍼레이터 복구 | MM2 자동 재개, backlog 소진 | autoRestart가 dedicated 모드의 수동 재시작 문제를 해결하는지 | 완료 |
| 6 | AZ 장애 | 한 AZ 노드 cordon + drain (또는 AWS FIS) | 쓰기 지속, 리더 이동, URP | rack awareness 효과 | 후보 |
| 7 | 롤링 업그레이드 | Strimzi로 설정 변경 → 롤링 재시작 | 프로듀서 실패 0 여부, 소요 시간 | 무중단 운영 근거 | 후보 |
| 8 | DC 간 지연 주입 | `tc netem` RTT 10 / 30 / 100ms | 복제 지연, RPO, 중복 | 리전 간 구성과 비교 | 후보 |
| 9 | DC 간 단절(split) | 링크만 차단 | 양쪽 쓰기 지속, 재연결 후 수렴, 순서 | 같은 키를 양쪽에서 쓸 때 문제 | 후보 |
| 10 | 처리량 한계 | `kafka-producer-perf-test` 단계적 증가 | 처리량 대비 p99, 복제 지연 | 파티션 수·배치 튜닝 근거 | 후보 |
| 11 | 디스크 압박 | 작은 EBS + retention 조정 | 디스크 경보 시점, 브로커 동작 | 운영 체크리스트 도출 | 후보 |

## 6. 관측 포인트

| 신호 | 위치 | 쿼리 |
|---|---|---|
| 브로커 생존 | Mimir | `max by (dc) (kafka_brokers)` |
| 복제 건강도 | Mimir | `sum by (dc) (kafka_topic_partition_under_replicated_partition)` |
| 컨슈머 지연 | Mimir | `sum by (dc, consumergroup, topic) (kafka_consumergroup_lag)` |
| DC 간 복제 지연 | Loki | `quantile_over_time(0.99, {service="consumer-dc2"} \| json origin_dc, latency_ms \| origin_dc="dc1" \| unwrap latency_ms [1m]) by (service)` (필드를 지정하지 않으면 order_id·trace_id까지 라벨이 되어 Loki 시계열 한도에 걸림) |
| 에러 로그 | Loki | `{service=~"producer-.*"} \|= "produce_failed"` |
| 크로스-DC 트레이스 | Tempo | `{resource.service.name="order-producer-dc1"} && {resource.service.name="order-consumer-dc2"}` |

로그의 `trace_id`를 클릭하면 Tempo 트레이스로, 트레이스에서 다시 해당 로그로 이동한다.

EKS에서 추가로 볼 지표:

| 신호 | 출처 | 용도 |
|---|---|---|
| MM2 replication-latency-ms, record-age-ms, 태스크 상태 | MM2(Connect) JMX | 로컬에서 발견한 "lag는 정상인데 복제는 멈춘" 상태를 잡는 지표 |
| 컨트롤러 리더, 메타데이터 로그 지연 | KRaft / `kafka-metadata-quorum.sh` | 쿼럼 건강도 |
| Strimzi 오퍼레이터 상태 | Kubernetes | 오퍼레이터가 내려가면 Kafka Pod가 복구되지 않음 |

알림 규칙 초안: 오프라인 파티션 > 0, URP 5분 이상 지속, MM2 태스크 FAILED, MM2 replication-latency가 기준선의 N배 초과, Strimzi 오퍼레이터 Pod 미가용.

## 7. 결과 요약

| 항목 | 로컬 | EKS |
|---|---|---|
| 정상 상태 E2E 지연 p99 | 같은 DC 9.9~10.6ms / DC 간 12.3~14.1ms | 같은 DC 9.0~9.2ms / DC 간 12.4~12.6ms |
| 브로커 1대 장애 | 실패 0, ISR 복귀 3초 | 실패 0, Pod 재스케줄 포함 ISR 복귀 27초 |
| 브로커 2대 장애 | 60초 중단, ack 2,018건 유실 0 · 중복 0 | 약 6.5분 중단, ack 2,440건 유실 0 · 중복 0, fatal 7회 모두 재전송 |
| 컨슈머 60초 중단 | lag 약 2,400 → 13초 소진 | lag 약 2,460 → 32초 소진 |
| DC1 장애 → DC2 failover | 20초 재개, RPO 0, 중복 522 | 5초 재개, RPO 0, 중복 490 |
| DC1 복구 시 복제 | 태스크 FAILED 후 미복구(1,326건 미복제) | MM2 Pod 재시작으로 자동 복구, 6,079건 전량 복제 |

발견한 문제 두 가지:
1. **클라이언트 측 유실:** idempotent 프로듀서(librdkafka)가 fatal 오류로 종료되며 ack 전 메시지가 실패 보고 없이 소실 → 미확인 메시지를 보관했다가 재전송하도록 `app/app.py` 수정
2. **복제 정지:** dedicated MM2가 대상 DC 장애 후 태스크를 복구하지 못하고 컨슈머 lag는 정상으로 표시 → 대상 DC 쪽 Connect 기반 MM2로 배치해 EKS에서 자동 복구 확인

상세는 [`results/local/RESULTS.md`](results/local/RESULTS.md), [`results/eks/RESULTS.md`](results/eks/RESULTS.md).

## 8. EKS 배포 기록 (2026-12-21)

### 배포한 구성

| 구분 | 내용 |
|---|---|
| 리전 | ap-northeast-2 (서울), 리전 1개 |
| 네트워크 | VPC 2개: DC1 `10.10.0.0/16`, DC2 `10.20.0.0/16`. 각 VPC public 3 / private 3 서브넷, NAT Gateway 1개. VPC peering + private 라우팅 |
| EKS | `kafka-poc-dc1`, `kafka-poc-dc2`: Kubernetes 1.37 (v1.37.3-eks), 관리형 노드 그룹 m6i.xlarge × 3 (AZ a/b/c) |
| EKS 애드온 | vpc-cni, eks-pod-identity-agent, coredns, kube-proxy, aws-ebs-csi-driver(Pod Identity 권한) |
| 접근 제어 | EKS API는 관리자 공인 IP/32만 허용(`admin_cidrs`), 노드 보안그룹은 상대 DC CIDR에만 NodePort(30000-32767) 개방 |
| 이미지 | ECR `kafka-poc-app` (producer/consumer, linux/amd64) |
| Kafka | Strimzi 0.47.0, Kafka 3.9.0 KRaft isolated. DC마다 controller 3(노드 ID 3~5) + broker 3(ID 0~2), rack=AZ, gp3 EBS(10Gi/20Gi) |
| 토픽 | `orders` 6 파티션, RF 3, min.insync 2 (KafkaTopic CR) |
| 복제 | KafkaMirrorMaker2 `from-dc2`(DC1에서 실행), `from-dc1`(DC2에서 실행). 상대 DC external NodePort로 consume, checkpoint·group offset sync 10초, autoRestart |
| 관측 | DC1 `obs`: Loki 3.3.2, Mimir 2.14.0, Tempo 2.6.1(각 internal NLB), Grafana 11.4.0(port-forward). 두 DC `obs`: Alloy v1.5.1 |
| 앱 | `app`: producer-dcX(20 msg/s, acks=all, idempotent, fatal 재전송), consumer-dcX, DC2 consumer-failover(평소 0) |

Terraform 생성 리소스: 136개 (VPC·서브넷·라우팅·NAT·EIP·peering·IAM·EKS·노드 그룹·애드온·ECR 등)

### 진행 타임라인 (KST)

| 시각 | 단계 |
|---|---|
| 20:50경 | `up.sh` 1차 실행: VPC·NAT·peering 생성, EKS 1.31 생성 시작 |
| 21:10경 | 1.31이 이미 지원 종료 버전임을 확인, terraform 중단(SIGINT) 후 1.37로 변경 |
| 21:15경 | 재실행 실패: 모듈의 create_before_destroy로 같은 이름 클러스터 충돌 → 1.31 클러스터만 `-target` destroy |
| 21:21 | EKS 1.37 클러스터 2개 생성 시작 |
| 21:33 | 노드 6대 Ready, ECR 이미지 push 완료 |
| 21:34 | Strimzi 0.45 오퍼레이터 CrashLoop → 0.47.0으로 변경, CRD 선적용 단계 추가 |
| 21:40 | Kafka 2개 Ready → MM2 2개 Ready → 관측 스택·Alloy·앱 배포 완료 |
| 21:43 | smoke 2/5 → DC2 Alloy 재시작, smoke 스크립트 수정 후 5/5 통과 |
| 21:44~22:06 | 정상 상태 지연, 시나리오 1~5 측정 |
| 22:06~22:25 | `down.sh`: terraform destroy 136개 삭제, 잔여 리소스 0 확인 |

### 계획과 달랐던 점, 발견한 문제

| # | 문제 | 원인 | 조치 | 반영 위치 |
|---|---|---|---|---|
| 1 | EKS 1.31 지정 | 계획 시 버전을 고정했으나 지원 목록(1.32~1.37)에 없음. 그대로 갔다면 생성 실패 또는 연장 지원 요금(클러스터당 $0.60/h) | 1.37로 변경 | `infra/variables.tf` |
| 2 | 버전 교체 시 클러스터 이름 충돌 | EKS 모듈이 교체 시 새 클러스터를 먼저 만듦(create_before_destroy) | 기존 클러스터만 `terraform destroy -target` 후 재적용 | 운영 절차 |
| 3 | Strimzi 0.45 오퍼레이터 CrashLoop | fabric8 6.13이 K8s 1.37 `/version`의 `emulationMajor` 필드를 파싱하지 못함 | Strimzi 0.47.0 (Kafka 3.9를 지원하는 마지막 계열, 0.48부터 Kafka 4.x만) | `scripts/eks/common.sh` |
| 4 | Helm 업그레이드 후에도 구 CRD | Helm은 `crds/`를 갱신하지 않음 | 설치 전 `helm show crds … \| kubectl apply --server-side` | `scripts/eks/up.sh` |
| 5 | DC2 → DC1 텔레메트리 전송 실패 | internal NLB DNS 전파 전에 Alloy가 기동 → gRPC가 주소 0개 상태로 재시도만 반복 | NLB DNS가 실제 조회될 때까지 대기 후 Alloy 배포 | `scripts/eks/common.sh` (`lb_host`) |
| 6 | smoke 3개 실패 | 임시 curl Pod가 끝난 뒤 attach 시도 | port-forward + 로컬 curl | `scripts/eks/smoke.sh` |
| 7 | 유실 대조에서 "미도착 4,328건" | kubelet 로그 로테이션(10MB)으로 `kubectl logs`가 최근 파일만 반환 | Loki로 재대조 → 미도착 0. 장시간 측정은 Loki 기준 | `results/eks/RESULTS.md` |

### 비용
- 단가(AWS Pricing API, 서울, 세전): m6i.xlarge $0.236/h, EKS $0.10/h, NAT $0.059/h, NLB $0.0225/h, gp3 $0.0912/GB-월, 공인 IPv4 $0.005/h
- 전체 구성 가동 시 약 **$1.9/h**. 이번 세션(노드 가동 약 1시간 + 1.31 클러스터·NAT 약 1시간)은 약 $3 내외로 추정

## 9. 한계와 다음 단계

로컬 환경의 한계와 EKS에서 확인한 것:

| 로컬의 한계 | EKS에서 |
|---|---|
| 단일 호스트라 DC 간 RTT가 0에 가까움 | VPC 간 실제 네트워크 경유 (DC 간 p99 +약 3.5ms). 이 처리량에서는 RPO 0 |
| combined 모드 | isolated 모드(컨트롤러 전용 노드)로 확인 |
| AZ 개념 없음 | rack=AZ로 복제본 분산. AZ 장애는 다음 후보(시나리오 6) |
| MM2 태스크 실패 시 수동 재시작 필요 | Connect 기반 MM2가 Pod 재시작으로 자동 복구 |
| 처리량 20 msg/s | 처리량 한계는 다음 후보(시나리오 10) |

남은 한계:
- RPO > 0 상황은 아직 재현하지 못했다. 처리량을 높이거나 `tc netem`으로 지연을 주입해야 한다(시나리오 8, 10).
- 보안(SASL/TLS, ACL), 디스크 장애는 범위 밖.
- 로컬의 MM2 오프셋 차이 기반 backlog 패널은 근사치(MM2는 오프셋을 보존하지 않음).
- 같은 리전 안의 VPC 2개라 온프레미스 IDC와는 다르다. 전용선 대역폭, 스토리지, 운영 주체가 다르다는 점을 감안해야 한다.
- Active-Active에서 같은 키를 양쪽 DC가 쓰는 경우의 순서·충돌 처리는 MM2만으로 해결되지 않는다. 키별 홈 DC 지정 같은 앱 설계가 필요하다(시나리오 9).
