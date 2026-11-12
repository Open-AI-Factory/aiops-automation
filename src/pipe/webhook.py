
"""
Alertmanager 웹훅 수신 서버 (:18081).

alert를 anomaly_events에 적재하고,
firing 건만 RCA 분류 후 후속 처리 큐로 넘긴다.
resolved는 기록만 수행한다.
"""

import json
import logging
import signal
import sys
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from src import config
from src.heal.pipeline import ensure_worker_started, submit_anomaly
from src.pipe.normalizer import parse_alertmanager_payload
from src.pipe.storage import (
    bulk_insert_with_retry,
    clickhouse_ping,
    save_failed_alerts,
)
from src.rca.analyzer import analyze_alert_event

logger = logging.getLogger(__name__)


class WebhookHandler(BaseHTTPRequestHandler):
    """Alertmanager 웹훅 HTTP 요청 처리."""

    def do_GET(self):
        if self.path == "/healthz":
            self._reply(200, "ok")
            return

        if self.path == "/readyz":
            status = 200 if clickhouse_ping() else 503
            message = "ready" if status == 200 else "clickhouse unavailable"
            self._reply(status, message)
            return

        self._reply(404, "not found")

    def do_POST(self):
        if self.path != "/alerts":
            self._reply(404, "not found")
            return

        length = int(self.headers.get("Content-Length", "0"))
        if not 0 < length <= config.MAX_BODY_BYTES:
            self._reply(400, "invalid content length")
            return

        records, payload = self._parse_request(length)
        if records is None:
            return

        rows = [record.to_ch_dict() for record in records]
        if not self._save_records(rows, payload):
            return

        dispatched = self._dispatch_firing_alerts(records)

        logger.info(
            "webhook_insert_ok rows=%d dispatched=%d",
            len(rows),
            dispatched,
        )
        self._reply(202, "accepted")

    def _parse_request(self, length):
        """요청 본문 파싱 및 Alertmanager 데이터 검증."""
        body = self.rfile.read(length)

        try:
            payload = json.loads(body)
            records = parse_alertmanager_payload(payload)
            return records, payload

        except (json.JSONDecodeError, ValueError, TypeError) as exc:
            logger.warning("webhook_validation_failed err=%s", exc)
            self._reply(400, str(exc))
            return None, None

    def _save_records(self, rows, payload):
        """ClickHouse 적재 및 실패 데이터 저장."""
        try:
            bulk_insert_with_retry(
                config.CLICKHOUSE_ANOMALY_TABLE,
                rows,
            )
            return True

        except Exception as exc:
            save_failed_alerts(rows, payload, str(exc))
            self._reply(503, "clickhouse insert failed")
            return False

    @staticmethod
    def _dispatch_firing_alerts(records):
        """firing 알림만 RCA 분석 후 후속 처리 큐로 전달."""
        dispatched = 0

        for record in records:
            if record.status != "firing":
                continue

            try:
                ctx = analyze_alert_event(record)
                submit_anomaly(ctx)
                dispatched += 1

            except Exception as exc:
                logger.error(
                    "webhook_rca_dispatch_error alert=%s err=%s",
                    record.alertname,
                    exc,
                )

        return dispatched

    def _reply(self, status: int, message: str):
        data = f"{message}\n".encode("utf-8")

        self.send_response(status)
        self.send_header("Content-Type", "text/plain; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, fmt, *args):
        logger.debug("http " + fmt, *args)


def _shutdown_handler(signum, frame):
    logger.info(
        "signal=%d received, stopping webhook server",
        signum,
    )
    sys.exit(0)


def run_server():
    """웹훅 수신 서버 초기화 및 실행."""
    signal.signal(signal.SIGTERM, _shutdown_handler)
    signal.signal(signal.SIGINT, _shutdown_handler)

    ensure_worker_started()

    server = ThreadingHTTPServer(
        (config.WEBHOOK_RECEIVER_HOST, config.WEBHOOK_RECEIVER_PORT),
        WebhookHandler,
    )

    logger.info(
        "webhook_receiver_started host=%s port=%d "
        "heal_enabled=%s allocation_forward=%s",
        config.WEBHOOK_RECEIVER_HOST,
        config.WEBHOOK_RECEIVER_PORT,
        config.HEAL_ENABLED,
        config.ALLOCATION_FORWARD_ENABLED,
    )

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
