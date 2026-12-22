# EKS 실측 결과 (2026-12-21)

환경: ap-northeast-2, VPC 2개(DC1 10.10/16, DC2 10.20/16) + VPC peering, EKS 1.37 × 2 (m6i.xlarge 3대씩, AZ 3곳),
Strimzi 0.47.0 · Kafka 3.9.0 KRaft **isolated**(controller 3 / broker 3, rack=AZ), KafkaMirrorMaker2(DC마다 상대 → 자기 DC, autoRestart),
관찰: DC1에 Loki/Mimir/Tempo/Grafana(internal NLB), 두 DC에 Alloy. 프로듀서 DC당 20 msg/s. 구성: [`eks-architecture.svg`](../../eks-architecture.svg).

## 로컬(Docker) vs EKS 비교

| 항목 | 로컬 (단일 호스트, combined) | EKS (VPC 2개, isolated) |
|---|---|---|
| 정상 상태 E2E 지연 p99 | 같은 DC 9.9~10.6ms / DC 간 12.3~14.1ms | 같은 DC **9.0~9.2ms** / DC 간 **12.4~12.6ms** (DC 간 +약 3.5ms, 실제 AZ·VPC 경유) |
| 브로커 1대 장애 | 실패 0, ISR 복귀 3초 | 실패 0 (556건 ack), 파드 재스케줄 포함 ISR 복귀 **27초** |
| 브로커 2대 장애 | 60초 중단, ack 2,018건 유실 0 · 중복 0, 프로듀서 fatal 1회 | 실제 중단 약 6.5분, ack 2,440건 **유실 0 · 중복 0**, fatal **7회** 모두 재전송으로 복구, 타임아웃 6,765건은 앱에 실패 보고 |
| 컨슈머 60초 중단 | lag 약 2,400 → 13초 소진 | lag 약 2,460(피크 2,718) → 파드 기동 포함 **32초** 소진 |
| DC1 비계획 장애 → DC2 failover | 20초 재개, RPO 0, 중복 522 | 파드 기동 포함 **5초** 재개, **RPO 0**, 중복 **490**, DC2 프로듀서 실패 0 |
| DC1 복구 시 DC2 → DC1 복제 | 기본 설정: 태스크 FAILED 후 미복구(1,326건 미복제) → `delivery.timeout.ms` 조정 필요 | 기본 설정 그대로 **자동 복구**: MM2 파드가 6회 재시작되며 스스로 회복, 장애 중 DC2 ack **6,079건 전량 DC1 도달**(수동 개입 0) |

## 시나리오 상세

### 1. 브로커 1대 장애 (`kubectl delete pod dc1-broker-0`)
- 6개 파티션 모두 URP(복제본이 브로커 3대에 분산되어 있으므로 전부 영향), 프로듀서 실패 0.
- Strimzi가 같은 노드·같은 EBS로 파드를 재생성 → ISR 복귀 27초 (로컬 3초 대비 파드 스케줄 + JVM 기동 시간).

### 2. 브로커 2대 장애 (오퍼레이터 0으로 축소 후 broker-1·2 삭제, 60초 후 오퍼레이터 복구)
- 오퍼레이터 복구 후 브로커 재기동까지 339초 → 실제 쓰기 불가 구간 약 6.5분.
- 그동안 idempotent 프로듀서 fatal 7회 발생, 매번 미확인(pending) 600여 건을 재전송 → **ack 기준 유실 0 · 중복 0** (로컬 수정 사항이 실제 네트워크에서도 유효).
- 회고: 오퍼레이터가 내려가 있으면 Strimzi는 파드를 복구하지 않는다 → **오퍼레이터 자체가 공용 Kafka의 가용성 구성 요소**이며, 오퍼레이터 장애 감시가 필요하다.

### 3. 컨슈머 지연 (`consumer-dc2` replicas 0 → 60초 → 1)
- lag 약 2,460 → 32초 소진. 로컬보다 긴 이유는 파드 재생성과 그룹 재참여.

### 4. DC1 비계획 장애 (오퍼레이터 0 + DC1 컨트롤러·브로커 6개 강제 종료, DC2 failover 컨슈머 기동)
- failover 컨슈머(group `order-processor-dc1`, `^dc1\.orders$`)가 번역된 오프셋으로 5초 만에 재개.
- DC1에서 ack된 628건 모두 DC1 또는 DC2에서 처리 → RPO 0. 오프셋 번역 오차로 490건 재처리.
- 회고: VPC 간 RTT가 생겼지만 이 처리량(20 msg/s)에서는 복제가 수 ms 안에 끝나 RPO 0. RPO > 0을 보려면 처리량을 높이거나 지연을 주입해야 함(README 5장 시나리오 8·10).

### 5. DC1 복구 (오퍼레이터 복구, failover 컨슈머 0)
- DC1 6개 파드 Ready 340초, consumer-dc1이 `dc2.orders`를 다시 받기 시작 371초.
- 장애 동안 DC1 MM2(대상 = DC1)는 Connect 내부 토픽과 대상 클러스터가 모두 사라져 파드가 6회 재시작됐지만, **DC1 복구 후 스스로 회복**해 장애 중 DC2 메시지 6,079건을 모두 복제했다. `.status.autoRestartStatuses`는 비어 있어, 회복은 커넥터 autoRestart가 아니라 **Connect 파드 재시작(liveness)** 경로로 이루어진 것으로 보인다.
- 로컬 dedicated MM2와의 차이: 프로세스 하나에 양방향이 있어 프로세스는 살아 있고 태스크만 FAILED로 남았다 → 아무도 재시작하지 않음. Connect 기반 MM2를 대상 DC 쪽에 두면, 대상 DC 장애가 곧 MM2 파드 장애가 되어 쿠버네티스가 재시작해 준다.

## 구축 중 발견한 문제

EKS 버전, Strimzi 호환성, NLB DNS 전파, 로그 로테이션 등 7건은 [README 8장](../../README.md#8-eks-배포-기록-2026-12-21)에 정리했다.

## 재현 방법
- 구축 `scripts/eks/up.sh` → `scripts/eks/smoke.sh` → 시나리오(이 문서의 명령) → `scripts/eks/down.sh`
- Kafka CLI는 `scripts/eks/kt.sh <dc> <tool> [args]`로 브로커 파드 안에서 실행
- 원본 로그는 저장소에서 제외(`.gitignore`)
