# aiops-automation

Open AI-Factory GPU 오케스트레이션의 **AIOps 운영 최적화·자동화**(L8) 저장소입니다. GPU 클러스터의 이상징후를 탐지하고, 탐지 결과와 클러스터 상태로 조치 정책을 만들어 승인을 거쳐 실행·검증합니다. 두 모듈을 합쳐 AAE(AIOps Automation Engine)라고 부릅니다.

| 폴더 | 모듈 | 하는 일 |
|---|---|---|
| [`anomaly-detection/`](./anomaly-detection) | 이기종 데이터 기반 GPU 클러스터 이상징후 탐지 모듈 | DCGM GPU 메트릭과 Alertmanager 알림을 받아 ClickHouse에 적재하고, 규칙으로 이상을 판정·분류해 자원 관리 모듈에 넘깁니다. |
| [`resource-management/`](./resource-management) | 자원 사용 패턴 기반 GPU 자원 관리 정책 생성 모듈 | 탐지 이벤트와 60초 주기 클러스터 상태로 조치 정책을 만들고, 승인 게이트웨이를 거쳐 실행·검증·원복합니다. 노드 확장·축소 정책을 포함합니다. |

두 모듈은 1차년도 시제품 「GPU 클러스터에서 정책 기반 노드 확장, 축소 및 이상징후 탐지 엔진」에서 판정과 정책을 맡습니다.

## 동작 흐름

1. anomaly-detection이 GPU 워커의 DCGM 메트릭(데이터 노드 Prometheus `/federate` 경유)과 Alertmanager 웹훅을 받아 ClickHouse에 적재합니다.
2. 슬라이딩 윈도우 규칙으로 이상을 판정하고, 결과를 `anomaly_events`에 기록한 뒤 resource-management의 `POST /events/anomaly`로 보냅니다.
3. resource-management는 탐지 이벤트와 60초 주기 폴링(Kubernetes 상태, GPU 사용률)으로 정책 후보를 만듭니다.
4. 승인 게이트웨이는 위험도 LOW를 자동 승인하고, MEDIUM·HIGH는 사람 승인을 기다립니다.
5. 승인된 정책을 실행하고 Kubernetes를 다시 읽어 검증합니다. 검증에 실패하면 원복하고, 결과를 ClickHouse `response_actions`에 기록합니다.

## 요구 사항

- Python 3.10 이상. 외부 패키지 없이 표준 라이브러리만 씁니다.
- 연동 대상: Kubernetes API(ServiceAccount 토큰), ClickHouse HTTP, Prometheus·Alertmanager.

## 빠른 시작

```bash
cd anomaly-detection
python3 -m unittest discover -s tests -v

cd ../resource-management
python3 -m unittest discover -s tests -v
```

anomaly-detection의 `test_e2e_smoke.py`와 `test_pipe.py`의 ping 시험은 ClickHouse(`127.0.0.1:8123`)가 있어야 통과하고, `test_promql_*`은 promtool이 없으면 건너뜁니다. 서비스 실행 방법은 각 모듈 README의 실행 절에 있습니다.

## 설정

- 설정은 환경 변수로만 받습니다. 변수 목록과 기본값은 각 모듈의 `.env.example`, 설명은 모듈 README의 환경변수 절과 `src/config.py`에 있습니다.
- 클러스터 주소, 토큰, 비밀번호는 저장소에 두지 않습니다. 문서와 시험에 나오는 `192.0.2.x`는 예시용 주소(RFC 5737)입니다.

## 안전 장치

- anomaly-detection의 자동 조치는 기본으로 꺼져 있습니다. `HEAL_AUTO_POD_RESTART=true`일 때 POD_OOM만 Pod를 재시작합니다.
- resource-management에서 클러스터를 바꾸는 정책은 모두 사람 승인(MEDIUM·HIGH)을 거칩니다.
- 노드 확장·축소는 논리 방식입니다. 축소는 cordon → 축출 → 노드 주석, 확장은 Ready와 GPU 장치 플러그인 확인 → uncordon입니다. EC2 전원 제어는 구현돼 있지만 기본으로 꺼져 있습니다(`NODE_SCALE_POWER=false`).
- 가상 상태로 만든 이상의 정책은 승인해도 실행하지 않습니다.
- 다른 모듈과의 연동은 설정할 때만 켜집니다. KETI 오케스트레이터(`KETI_ORCHESTRATOR_URL`)가 비어 있으면 재배치·확장 권고는 기록만 남기고, 이노그리드 관측 envelope 수신(`GPUORC_ENABLED`)은 기본으로 꺼져 있습니다.

## 상태

- 1차년도(2026) 시제품 판이며 버전은 0.1.0입니다. Kubernetes 시험 클러스터(NVIDIA T4 GPU 워커)를 대상으로 개발했습니다.
- 서버 설치 묶음(systemd 유닛, 설치 스크립트, 환경 파일 틀)과 모듈 README가 가리키는 `Docs/` 문서(이상징후 정의문서 등)는 이 저장소에 넣지 않았습니다.

## 저장소 구조

```text
anomaly-detection/      이상징후 탐지 모듈
  src/                  pipe(수집·적재), rca(규칙 판정·분류), heal(후속 처리), integration(자원 관리 모듈 연계)
  scripts/              실행 진입점
  rules/                이상징후 탐지 카탈로그
  deploy/               Prometheus 규칙과 매니페스트 원본
  tests/
resource-management/    자원 관리 정책 생성 모듈
  src/                  dpe(정책 판단), gateway(승인), heal(실행·검증·원복), k8s, proxy(오케스트레이터 대행), integration
  scripts/              실행 진입점
  deploy/               ClickHouse 테이블 정의
  tests/
```

## 라이선스

Apache License 2.0. [LICENSE](./LICENSE)를 참고하세요.
