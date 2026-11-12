"""HEAL 정상 경로의 HTTP 연동 테스트. 운영 서버나 실제 Pod를 사용하지 않는다."""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import parse_qs, urlsplit

import pytest

from src import config
from src.heal import pipeline, validator
from src.models import AnomalyContext, AnomalyType, HealAction, HealActionType, HealStatus, Severity


@dataclass(frozen=True, slots=True)
class CapturedRequest:
    method: str
    path: str
    query: dict[str, list[str]]
    body: bytes


@pytest.fixture
def pipeline_backend() -> Iterator[tuple[str, list[CapturedRequest]]]:
    requests: list[CapturedRequest] = []

    class Handler(BaseHTTPRequestHandler):
        def record_request(self) -> CapturedRequest:
            target = urlsplit(self.path)
            request = CapturedRequest(
                method=self.command,
                path=target.path,
                query=parse_qs(target.query),
                body=self.rfile.read(int(self.headers.get("Content-Length", "0"))),
            )
            requests.append(request)
            return request

        def do_POST(self) -> None:  # noqa: N802
            request = self.record_request()
            status = HTTPStatus.BAD_REQUEST
            if request.path == "/events/anomaly":
                status = HTTPStatus.ACCEPTED
            elif request.path == "/clickhouse" and request.query.get("query") == [
                "INSERT INTO observability.anomaly_events FORMAT JSONEachRow",
            ]:
                status = HTTPStatus.OK
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def do_GET(self) -> None:  # noqa: N802
            request = self.record_request()
            valid = request.path == "/clickhouse" and request.query.get("param_metric") == [
                "gpu_temperature",
            ]
            body = b"60\n" if valid else b"Unexpected metric query"
            self.send_response(HTTPStatus.OK if valid else HTTPStatus.BAD_REQUEST)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.01}, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{server.server_port}", requests
        finally:
            server.shutdown()
            thread.join(timeout=5)
            assert not thread.is_alive(), "HTTP test server did not stop"


def test_handle_anomaly_persists_forwards_and_verifies_normalized_temperature(
    pipeline_backend: tuple[str, list[CapturedRequest]],
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    # Given: 과열 WARNING 사건, 정상 온도 60도를 반환하는 로컬 ClickHouse 대역.
    base_url, requests = pipeline_backend
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")
    monkeypatch.setattr(config, "CLICKHOUSE_HTTP_URL", f"{base_url}/clickhouse")
    monkeypatch.setattr(config, "CLICKHOUSE_ANOMALY_TABLE", "observability.anomaly_events")
    monkeypatch.setattr(config, "ALLOCATION_EVENT_URL", f"{base_url}/events/anomaly")
    monkeypatch.setattr(config, "ALLOCATION_FORWARD_ENABLED", True)
    monkeypatch.setattr(config, "ALLOCATION_FORWARD_TIMEOUT_SECONDS", 2)
    monkeypatch.setattr(config, "FAILED_ALLOCATION_EVENTS_PATH", str(tmp_path / "failed.jsonl"))
    monkeypatch.setattr(config, "CLICKHOUSE_INSERT_RETRIES", 1)
    monkeypatch.setattr(config, "HEAL_ENABLED", True)
    monkeypatch.setattr(config, "HEAL_VERIFY_TIMEOUT_SECONDS", 2)
    monkeypatch.setattr(config, "RULE_GPU_TEMP_HIGH_CELSIUS", 85.0)
    context = AnomalyContext(
        anomaly_id="PIPELINE-TEMP-001",
        detected_at="2026-11-12 00:00:00.000",
        anomaly_type=AnomalyType.GPU_TEMP_HIGH,
        severity=Severity.WARNING,
        node_id="gpu-test-node",
        gpu_id="0",
        confidence=1.0,
        rule_id="RULE-GPU-TEMP-HIGH",
        description="GPU temperature exceeded 85 C",
        evidence={"gpu_temperature": [90.0]},
    )
    verified_actions: list[HealAction] = []

    def observe_verification(action: HealAction) -> HealAction:
        verified = validator.verify(action)
        verified_actions.append(verified)
        return verified

    # 결과를 관찰하되 실제 검증 함수와 HTTP 어댑터는 그대로 실행한다.
    monkeypatch.setattr(pipeline, "verify", observe_verification)

    # When: 실제 파이프라인에서 이상 한 건을 처리한다.
    pipeline.handle_anomaly(context)

    # Then: 같은 사건이 저장/전달되고, 알림 조치 후 실측값으로 정상화된다.
    assert [(request.method, request.path) for request in requests] == [
        ("POST", "/clickhouse"), ("POST", "/events/anomaly"), ("GET", "/clickhouse"),
    ]
    persisted = json.loads(requests[0].body)
    assert persisted["fingerprint"] == context.anomaly_id
    assert persisted["labels"]["node"] == context.node_id
    assert json.loads(persisted["raw_payload"]) == context.to_dict()
    assert json.loads(requests[1].body) == context.to_dict()
    assert requests[2].query["param_node"] == [context.node_id]
    assert requests[2].query["param_gpu"] == [context.gpu_id]
    assert len(verified_actions) == 1
    action = verified_actions[0]
    assert action.action_type == HealActionType.ALERT_NOTIFY
    assert action.status == HealStatus.SUCCESS
    assert action.executed_at is not None
    assert action.verified_at is not None
    assert action.result["verified"] is True
    assert action.result["verify_mode"] == "metric_normalized"
    assert not (tmp_path / "failed.jsonl").exists()
