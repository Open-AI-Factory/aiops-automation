
"""DCGM exporter(:9400) 스크랩 → 표준 메트릭 변환 → receiver(:18080) POST."""

import json
import logging
import re
import time
import urllib.request
from urllib.request import Request

from src import config


logger = logging.getLogger(__name__)

# METRIC{label="v",...} value
_METRIC_LINE_RE = re.compile(
    r"^(?P<name>[A-Za-z_:][A-Za-z0-9_:]*)\{(?P<labels>[^}]*)\}\s+"
    r"(?P<value>[0-9.eE+\-]+|NaN)\s*$",
    re.MULTILINE,
)
_LABEL_RE = re.compile(r'(\w+)="((?:[^"\\]|\\.)*)"')


def fetch_metrics_text(
    url: str | None = None,
    timeout: float = 5.0,
) -> str:
    """DCGM exporter에서 메트릭 텍스트를 조회한다."""
    target = url or config.GPU_METRICS_URL

    with urllib.request.urlopen(target, timeout=timeout) as response:
        return response.read().decode("utf-8", errors="replace")


def _parse_labels(labels_text: str) -> dict[str, str]:
    """메트릭 라벨 문자열을 딕셔너리로 변환한다."""
    return {
        match.group(1): match.group(2)
        for match in _LABEL_RE.finditer(labels_text)
    }


def _resolve_node_id(labels: dict[str, str]) -> str:
    """설정값 또는 DCGM 라벨에서 노드 ID를 결정한다."""
    return (
        config.FORWARDER_FORCE_NODE_ID
        or labels.get(
            "hostname",
            labels.get("Hostname", config.FORWARDER_DEFAULT_NODE_ID),
        )
    )


def _build_metric_record(
    metric_name: str,
    value: float,
    labels: dict[str, str],
    timestamp: int,
) -> dict:
    """Receiver 입력 형식의 메트릭 레코드를 생성한다."""
    return {
        "timestamp": timestamp,
        "node_id": _resolve_node_id(labels),
        "gpu_id": labels.get("gpu", labels.get("GPU", "0")),
        "metric_name": metric_name,
        "value": value,
    }


def extract_metrics(metrics_text: str) -> list[dict]:
    """DCGM_METRIC_MAP에 등록된 메트릭을 GPU별로 추출한다."""
    timestamp = int(time.time())
    records: list[dict] = []

    for match in _METRIC_LINE_RE.finditer(metrics_text):
        metric_name = config.DCGM_METRIC_MAP.get(match.group("name"))

        if metric_name is None:
            continue

        try:
            value = float(match.group("value"))
        except ValueError:
            continue

        labels = _parse_labels(match.group("labels"))

        record = _build_metric_record(
            metric_name=metric_name,
            value=value,
            labels=labels,
            timestamp=timestamp,
        )
        records.append(record)

    return records


def send_metric(
    metric: dict,
    url: str | None = None,
    timeout: float = 5.0,
) -> int:
    """메트릭 레코드를 Receiver에 POST로 전달한다."""
    target = url or config.DATA_NODE_URL
    body = json.dumps(metric, separators=(",", ":")).encode("utf-8")

    request = Request(
        target,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    with urllib.request.urlopen(request, timeout=timeout) as response:
        response.read()
        return response.status


def forward_once() -> tuple[int, int]:
    """메트릭을 수집하고 전송한 뒤 (성공, 실패) 건수를 반환한다."""
    metrics_text = fetch_metrics_text()
    records = extract_metrics(metrics_text)

    if not records:
        logger.warning(
            "forwarder_no_metrics url=%s",
            config.GPU_METRICS_URL,
        )
        return (0, 0)

    success_count = 0
    failure_count = 0

    for record in records:
        try:
            status = send_metric(record)

            if 200 <= status < 300:
                success_count += 1
            else:
                failure_count += 1
                logger.warning(
                    "forward_bad_status status=%d metric=%s",
                    status,
                    record["metric_name"],
                )

        except Exception as exc:
            failure_count += 1
            logger.error(
                "forward_send_failed metric=%s err=%s",
                record["metric_name"],
                exc,
            )

    logger.info(
        "forward_cycle_done sent=%d failed=%d",
        success_count,
        failure_count,
    )

    return (success_count, failure_count)


def run_loop() -> None:
    """설정된 주기마다 DCGM 메트릭을 수집하고 전달한다."""
    logger.info(
        "forwarder_started source=%s sink=%s interval=%.1fs metrics=%s",
        config.GPU_METRICS_URL,
        config.DATA_NODE_URL,
        config.FORWARD_INTERVAL_SECONDS,
        sorted(config.DCGM_METRIC_MAP.values()),
    )

    while True:
        try:
            forward_once()
        except Exception as exc:
            logger.error(
                "forward_cycle_error err=%s",
                exc,
            )

        time.sleep(config.FORWARD_INTERVAL_SECONDS)
