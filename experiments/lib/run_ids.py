from __future__ import annotations

from datetime import datetime, timezone


def utc_timestamp() -> str:
    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def safe_run_name(value: str) -> str:
    return "".join(char if char.isalnum() or char in {"-", "_"} else "_" for char in value.lower())


def default_run_id(scenario_name: str) -> str:
    return f"{safe_run_name(scenario_name)}-{utc_timestamp()}"
