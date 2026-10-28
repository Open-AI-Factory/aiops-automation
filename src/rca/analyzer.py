
"""규칙 기반 이상 탐지 및 웹훅 이벤트 분석.

- GPU별 최근 메트릭 윈도우를 기반으로 RULE_REGISTRY 평가
- (node_id, gpu_id, rule_id) 단위 쿨다운 적용
- 웹훅 이벤트는 규칙 평가 없이 AnomalyContext로 변환
- OOM 관련 이벤트는 RULE-POD-OOM으로 분류
"""

import logging
import time
import uuid
from collections import defaultdict, deque
from threading import Lock

from src import config
from src.models import (
    AnomalyContext,
    AnomalyEventRecord,
    AnomalyType,
    GpuMetricRecord,
    Severity,
)
from src.rca.rules import RULE_REGISTRY

logger = logging.getLogger(__name__)

_WINDOW_SIZE = 10

# node_id -> gpu_id -> metric_name -> 최근 측정값
MetricWindow = deque[float]
GpuState = dict[str, MetricWindow]
NodeState = dict[str, GpuState]
CooldownKey = tuple[str, str, str]


def _create_metric_window() -> MetricWindow:
    return deque(maxlen=_WINDOW_SIZE)


def _create_gpu_state() -> GpuState:
    return defaultdict(_create_metric_window)


def _create_node_state() -> NodeState:
    return defaultdict(_create_gpu_state)


_state: dict[str, NodeState] = defaultdict(_create_node_state)
_state_lock = Lock()

# (node_id, gpu_id, rule_id) -> 마지막 발화 시각
_last_fired: dict[CooldownKey, float] = {}
_fired_lock = Lock()


def _cooldown_active(node_id: str, gpu_id: str, rule_id: str) -> bool:
    """쿨다운 여부를 확인하고, 발화 가능하면 현재 시각을 기록한다."""
    key = (node_id, gpu_id, rule_id)
    now = time.monotonic()

    with _fired_lock:
        last_fired = _last_fired.get(key)

        if (
            last_fired is not None
            and now - last_fired < config.RCA_COOLDOWN_SECONDS
        ):
            return True

        _last_fired[key] = now
        return False


def _update_metric_window(record: GpuMetricRecord) -> dict[str, list[float]]:
    """메트릭을 저장하고 해당 GPU의 윈도우 스냅샷을 반환한다."""
    with _state_lock:
        gpu_state = _state[record.node_id][record.gpu_id]
        gpu_state[record.metric_name].append(record.value)

        return {
            metric_name: list(values)
            for metric_name, values in gpu_state.items()
        }


def _build_metric_anomaly(
    record: GpuMetricRecord,
    rule,
    gpu_state: dict[str, list[float]],
) -> AnomalyContext:
    """규칙에 매칭된 메트릭을 AnomalyContext로 변환한다."""
    return AnomalyContext(
        anomaly_id=f"{rule.rule_id}-{uuid.uuid4().hex[:8]}",
        detected_at=record.event_time,
        anomaly_type=rule.anomaly_type,
        severity=rule.severity,
        node_id=record.node_id,
        gpu_id=record.gpu_id,
        confidence=1.0,
        rule_id=rule.rule_id,
        description=rule.description,
        evidence={
            metric_name: values[-3:]
            for metric_name, values in gpu_state.items()
            if values
        },
    )


def reset_state() -> None:
    """테스트용 메트릭 윈도우 및 쿨다운 상태 초기화."""
    with _state_lock:
        _state.clear()

    with _fired_lock:
        _last_fired.clear()


def ingest_metric(record: GpuMetricRecord) -> list[AnomalyContext]:
    """메트릭을 수집하고 등록된 이상 탐지 규칙을 평가한다."""
    gpu_state = _update_metric_window(record)
    anomalies: list[AnomalyContext] = []

    for rule in RULE_REGISTRY:
        try:
            if not rule.check(gpu_state):
                continue

            if _cooldown_active(record.node_id, record.gpu_id, rule.rule_id):
                logger.debug(
                    "anomaly_suppressed_cooldown rule=%s node=%s gpu=%s",
                    rule.rule_id,
                    record.node_id,
                    record.gpu_id,
                )
                continue

            anomaly = _build_metric_anomaly(record, rule, gpu_state)
            anomalies.append(anomaly)

            logger.warning(
                "anomaly_detected rule=%s node=%s gpu=%s severity=%s",
                rule.rule_id,
                record.node_id,
                record.gpu_id,
                rule.severity.value,
            )

        except Exception as exc:
            logger.error(
                "rule_check_error rule=%s err=%s",
                rule.rule_id,
                exc,
            )

    return anomalies


def _is_pod_oom(record: AnomalyEventRecord) -> bool:
    """알림 이름과 reason을 기준으로 OOM 이벤트 여부를 판별한다."""
    alertname = record.alertname.lower()
    reason = str(record.labels.get("reason", "")).lower()

    return (
        "oom" in alertname
        or reason == "oomkilled"
        or "oomkilled" in reason
    )


def _resolve_severity(value: str) -> Severity:
    """웹훅 severity 문자열을 Severity 열거형으로 변환한다."""
    severity_map = {
        "critical": Severity.CRITICAL,
        "warning": Severity.WARNING,
        "info": Severity.INFO,
    }
    return severity_map.get(value.lower(), Severity.WARNING)


def _build_alert_evidence(record: AnomalyEventRecord) -> dict:
    """웹훅 이벤트의 공통 증거 데이터를 구성한다."""
    return {
        "alertname": record.alertname,
        "status": record.status,
        "pod": record.labels.get(
            "pod",
            record.labels.get("pod_name"),
        ) or "",
        "namespace": record.labels.get("namespace", "default"),
        "labels": record.labels,
    }


def analyze_alert_event(record: AnomalyEventRecord) -> AnomalyContext:
    """웹훅 이벤트를 규칙 평가 없이 AnomalyContext로 변환한다."""
    is_oom = _is_pod_oom(record)

    if is_oom:
        anomaly_id = f"POD-OOM-{record.fingerprint[:8]}"
        anomaly_type = AnomalyType.POD_OOM
        severity = Severity.CRITICAL
        rule_id = "RULE-POD-OOM"
        description = (
            f"[{record.alertname}] Pod OOMKilled 이벤트가 감지되었습니다. "
            "컨테이너 메모리 한도 부족 또는 메모리 누수가 원인으로 특정됩니다."
        )
    else:
        anomaly_id = f"ALERT-{record.fingerprint[:8]}"
        anomaly_type = AnomalyType.ALERT_FIRING
        severity = _resolve_severity(record.severity)
        rule_id = "RULE-ALERT-FIRING"
        description = (
            f"[{record.alertname}] "
            f"{record.annotations.get('summary', record.alertname)}"
        )

    return AnomalyContext(
        anomaly_id=anomaly_id,
        detected_at=record.event_time,
        anomaly_type=anomaly_type,
        severity=severity,
        node_id=record.labels.get(
            "instance",
            record.labels.get("node", "unknown"),
        ),
        gpu_id=record.labels.get("gpu", None),
        confidence=1.0,
        rule_id=rule_id,
        description=description,
        evidence=_build_alert_evidence(record),
    )
