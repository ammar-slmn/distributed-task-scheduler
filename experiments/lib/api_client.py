from __future__ import annotations

import time

import requests

from experiments.lib.types import ClientResponse, JsonObject


class ApiClient:
    def __init__(
        self, base_url: str = "http://localhost:8080", timeout_seconds: int = 10
    ):
        self.base_url = base_url.rstrip("/")
        self.timeout_seconds = timeout_seconds

    def readiness(self) -> bool:
        try:
            response = requests.get(
                f"{self.base_url}/actuator/health/readiness",
                timeout=self.timeout_seconds,
            )
            return response.ok and response.json().get("status") == "UP"
        except requests.RequestException:
            return False

    def submit_task(
        self,
        task_type: str,
        payload: JsonObject,
        correlation_id: str,
        idempotency_key: str | None = None,
        scheduled_time: str | None = None,
    ) -> ClientResponse:
        body: JsonObject = {"task_type": task_type, "payload": payload}
        if idempotency_key:
            body["idempotency_key"] = idempotency_key
        if scheduled_time:
            body["scheduled_time"] = scheduled_time

        started = time.perf_counter()
        try:
            response = requests.post(
                f"{self.base_url}/tasks",
                json=body,
                headers={"X-Correlation-Id": correlation_id},
                timeout=self.timeout_seconds,
            )
            latency_ms = (time.perf_counter() - started) * 1000
            response_json = parse_response_body(response)
            return {
                "correlation_id": correlation_id,
                "task_type": task_type,
                "status_code": response.status_code,
                "ok": response.ok,
                "latency_ms": round(latency_ms, 3),
                "task_id": response_json.get("id"),
                "task_status": response_json.get("status"),
                "response": response_json,
            }
        except requests.RequestException as exception:
            latency_ms = (time.perf_counter() - started) * 1000
            return {
                "correlation_id": correlation_id,
                "task_type": task_type,
                "status_code": None,
                "ok": False,
                "latency_ms": round(latency_ms, 3),
                "task_id": None,
                "task_status": None,
                "error": str(exception),
            }


def parse_response_body(response: requests.Response) -> JsonObject:
    if not response.content:
        return {}
    try:
        parsed = response.json()
    except ValueError:
        return {"raw_body": response.text}
    return parsed if isinstance(parsed, dict) else {"raw_body": parsed}
