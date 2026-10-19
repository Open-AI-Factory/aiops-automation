
"""1차년도 규칙/임계치 baseline.

2차년도 M1 모델 도입 시에도 규칙 기반 탐지를 baseline으로 유지하며 병행 운용한다.
"""

from dataclasses import dataclass
from typing import Callable

from src import config
from src.models import AnomalyType, Severity


MetricState = dict[str, list[float]]
RuleCheck = Callable[[MetricState], bool]


@dataclass(frozen=True)
class Rule:
    """이상 탐지 규칙 정의."""

    rule_id: str
    anomaly_type: AnomalyType
    severity: Severity
    description: str
    check: RuleCheck


def _gpu_temp_high(state: MetricState) -> bool:
    """GPU 온도가 설정된 임계치를 초과하는지 확인."""
    temps = state.get("gpu_temperature", [])

    return bool(
        temps
        and temps[-1] > config.RULE_GPU_TEMP_HIGH_CELSIUS
    )


def _gpu_mem_leak(state: MetricState) -> bool:
    """GPU 메모리 사용률이 연속으로 임계치를 초과하는지 확인."""
    values = state.get("gpu_memory_used", [])
    sample_count = config.RULE_GPU_MEM_LEAK_CONSECUTIVE_SAMPLES

    if len(values) < sample_count:
        return False

    return all(
        value > config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT
        for value in values[-sample_count:]
    )


def _gpu_stall(state: MetricState) -> bool:
    """GPU 메모리를 점유한 상태에서 연산 활동이 낮은지 확인."""
    memory = state.get("gpu_memory_used", [])
    utilization = state.get("gpu_utilization", [])

    if not memory or not utilization:
        return False

    return (
        memory[-1] > config.RULE_GPU_MEM_LEAK_THRESHOLD_PCT
        and utilization[-1] < config.RULE_GPU_STALL_UTIL_LOW
    )


RULE_REGISTRY: list[Rule] = [
    Rule(
        rule_id="RULE-GPU-TEMP-HIGH",
        anomaly_type=AnomalyType.GPU_TEMP_HIGH,
        severity=Severity.CRITICAL,
        description=(
            "GPU 온도가 임계치를 초과했습니다. "
            "쿨링 장애 또는 비정상적인 부하가 의심됩니다."
        ),
        check=_gpu_temp_high,
    ),
    Rule(
        rule_id="RULE-GPU-MEM-LEAK",
        anomaly_type=AnomalyType.GPU_MEM_LEAK,
        severity=Severity.WARNING,
        description=(
            "GPU 메모리 사용률이 지속적으로 임계치를 초과합니다. "
            "메모리 누수가 의심됩니다."
        ),
        check=_gpu_mem_leak,
    ),
    Rule(
        rule_id="RULE-GPU-STALL",
        anomaly_type=AnomalyType.GPU_STALL,
        severity=Severity.WARNING,
        description=(
            "GPU 메모리 점유 중이나 연산 활동(Utilization)이 비정상적으로 낮습니다. "
            "워크로드 데드락 또는 멈춤이 의심됩니다."
        ),
        check=_gpu_stall,
    ),
]
