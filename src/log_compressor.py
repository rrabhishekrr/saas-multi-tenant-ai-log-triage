#!/usr/bin/env python3
"""Deterministic multi-tenant log compressor for subscription-hub.

The local CLI is the v1 portfolio path. It reads synthetic CloudWatch events,
keeps the lines that belong to one tenant and one identifier, and writes a
small RCA packet. sla_tier selects the model. This CLI does not call the
model. The Bedrock call is the Lambda step in docs/aws_architecture.puml.

Pipeline
    1. Resolve customer and environment in config/tenants.yaml.
    2. Ingest logs from the local fixture, or from CloudWatch Logs Insights.
    3. Filter to tenant_id plus order_id, subscriber_id, msisdn, or payment_id.
    4. Keep a tight execution window around the latest error.
    5. Collapse repeated 24-hour error signatures to a count.
    6. Route on sla_tier and report raw bytes versus compressed bytes.

The standard library is enough for --source local, including the YAML reader.
--source aws imports boto3 inside fetch_from_cloudwatch_insights and uses
ambient IAM credentials. No access key is read or embedded.
"""

from __future__ import annotations

import argparse
import json
import math
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parent.parent
CONFIG_PATH = ROOT / "config" / "tenants.yaml"
FIXTURE_PATH = ROOT / "data" / "sample_cloudwatch_logs.json"
OUTPUT_PATH = ROOT / "data" / "sample_rca_output.json"

PRODUCT = "subscription-hub"
LOOKBACK_MS = 24 * 60 * 60 * 1000
TRACE_WINDOW_MS = 5 * 60 * 1000
INSIGHTS_TIMEOUT_SECONDS = 30
INSIGHTS_POLL_SECONDS = 0.5
INSIGHTS_LIMIT = 10000
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z0-9+\-_.]{3,64}$")
TENANT_PATTERN = re.compile(r"^[A-Za-z0-9_\-]{3,64}$")
ID_FIELDS = ("order_id", "subscriber_id", "msisdn", "payment_id")

# Known tiers are pinned so a config edit cannot silently send production
# traffic to the cheap model, or UAT traffic to the production model.
# A tier that is not listed here is allowed through at priority P2; adding
# a product in v2 does not require a new tier.
TIER_POLICY = {
    "Platinum": {
        "ai_model_tier": "sonnet",
        "response_sla_minutes": 15,
        "priority": "P1",
    },
    "Standard": {
        "ai_model_tier": "haiku-fast",
        "response_sla_minutes": 240,
        "priority": "P3",
    },
}

EPILOG = """examples:
  python src/log_compressor.py --customer nova-telecom --env prod --id ORD-90412 --source local
  python src/log_compressor.py --customer nova-telecom --env prod --id +15551239012 --source local
  python src/log_compressor.py --customer nova-telecom --env prod --id ORD-90412 --source aws

--source aws needs boto3 and an ambient IAM role or AWS SSO session.
It is not used by CI. --source local needs neither credentials nor packages.
"""


@dataclass(frozen=True)
class NormalizedEvent:
    """One CloudWatch event reduced to the fields the compressor understands."""

    event_id: str
    timestamp_ms: int
    log_group: str
    log_stream: str
    raw_message: str
    level: str
    tenant_id: str
    order_id: str | None
    subscriber_id: str | None
    msisdn: str | None
    payment_id: str | None
    trace_id: str | None
    service: str | None
    operation: str | None
    order_state: str | None
    status_code: int | None
    error_class: str | None
    result: str | None
    detail: str | None
    is_error: bool


def die(message: str, code: int) -> None:
    """Print a one-line failure and stop. Codes: 2 policy/usage, 3 no match, 4 runtime."""

    print(message, file=sys.stderr)
    raise SystemExit(code)


def display_path(path: Path) -> str:
    try:
        return path.relative_to(ROOT).as_posix()
    except ValueError:
        return path.as_posix()


# --- Lightweight YAML subset -------------------------------------------------
# The supported document is mappings, nested mappings, and lists of scalars.
# That is the whole of config/tenants.yaml. PyYAML is intentionally not used.


def strip_inline_comment(line: str) -> str:
    in_single = False
    in_double = False
    for index, char in enumerate(line):
        if char == "'" and not in_double:
            in_single = not in_single
        elif char == '"' and not in_single:
            in_double = not in_double
        elif char == "#" and not in_single and not in_double:
            return line[:index].rstrip()
    return line.rstrip()


def parse_scalar(value: str) -> Any:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
        return value[1:-1]
    lowered = value.lower()
    if lowered in {"true", "false"}:
        return lowered == "true"
    if lowered in {"null", "~"}:
        return None
    if re.fullmatch(r"-?\d+", value):
        return int(value)
    if re.fullmatch(r"-?\d+\.\d+", value):
        return float(value)
    return value


def parse_simple_yaml(text: str) -> dict[str, Any]:
    """Parse the tenant registry without a third-party YAML library."""

    lines: list[tuple[int, str, int]] = []
    for lineno, raw in enumerate(text.splitlines(), 1):
        if not raw.strip():
            continue
        if "\t" in raw:
            raise ValueError(f"tabs are not allowed in tenants.yaml (line {lineno})")
        if raw.lstrip(" ").startswith("#"):
            continue
        indent = len(raw) - len(raw.lstrip(" "))
        content = strip_inline_comment(raw.strip())
        if content:
            lines.append((indent, content, lineno))

    root: dict[str, Any] = {}
    stack: list[tuple[int, Any]] = [(-1, root)]

    for index, (indent, content, lineno) in enumerate(lines):
        while len(stack) > 1 and indent <= stack[-1][0]:
            stack.pop()
        container = stack[-1][1]

        if content.startswith("- "):
            if not isinstance(container, list):
                raise ValueError(f"list item is not inside a list (line {lineno})")
            container.append(parse_scalar(content[2:].strip()))
            continue
        if content.startswith("-"):
            raise ValueError(f"unsupported list syntax (line {lineno})")
        if ":" not in content:
            raise ValueError(f"expected 'key: value' (line {lineno})")

        key, _, raw_value = content.partition(":")
        key = key.strip()
        raw_value = raw_value.strip()
        if not key:
            raise ValueError(f"empty key (line {lineno})")
        if not isinstance(container, dict):
            raise ValueError(f"key {key!r} is not inside a mapping (line {lineno})")

        if raw_value == "":
            nxt = lines[index + 1] if index + 1 < len(lines) else None
            child: Any = [] if nxt and nxt[0] > indent and nxt[1].startswith("- ") else {}
            container[key] = child
            stack.append((indent, child))
        else:
            container[key] = parse_scalar(raw_value)

    return root


def load_config() -> dict[str, Any]:
    if not CONFIG_PATH.is_file():
        die(f"Tenant config not found: {display_path(CONFIG_PATH)}", 2)
    try:
        return parse_simple_yaml(CONFIG_PATH.read_text(encoding="utf-8"))
    except ValueError as exc:
        die(f"Could not parse {display_path(CONFIG_PATH)}: {exc}", 2)


def resolve_environment(config: dict[str, Any], customer: str, environment: str) -> dict[str, Any]:
    products = config.get("products")
    if not isinstance(products, dict) or PRODUCT not in products:
        die(f"v1 reads products.{PRODUCT} only. Add that block to tenants.yaml.", 2)
    product = products[PRODUCT]
    customers = product.get("customers") if isinstance(product, dict) else None
    if not isinstance(customers, dict) or customer not in customers:
        known = ", ".join(sorted(customers)) if isinstance(customers, dict) else "(none)"
        die(f"Unknown customer '{customer}'. Known customers: {known}", 2)
    environments = customers[customer].get("environments")
    if not isinstance(environments, dict) or environment not in environments:
        known_envs = ", ".join(sorted(environments)) if isinstance(environments, dict) else "(none)"
        die(
            f"Unknown environment '{environment}' for {customer}. Known environments: {known_envs}",
            2,
        )
    env = environments[environment]
    required = (
        "tenant_id",
        "sla_tier",
        "response_sla_minutes",
        "ai_model_tier",
        "token_budget",
        "max_context_events",
        "region",
        "log_group",
        "error_patterns",
    )
    missing = [key for key in required if key not in env]
    if missing:
        die(f"Environment {customer}/{environment} is missing: {', '.join(missing)}", 2)
    if not isinstance(env["error_patterns"], list) or not env["error_patterns"]:
        die(f"Environment {customer}/{environment} needs a non-empty error_patterns list.", 2)
    return env


def enforce_tier_policy(env: dict[str, Any]) -> str:
    """Return the queue priority for this sla_tier, or stop on a known-tier drift.

    Platinum must stay on sonnet with a 15-minute clock. Standard must stay
    on haiku-fast with a 240-minute clock. token_budget still comes from the
    environment block, so the ceiling can be tuned without moving the model.
    """

    tier = str(env["sla_tier"])
    contract = TIER_POLICY.get(tier)
    if contract is None:
        return "P2"
    model = str(env["ai_model_tier"])
    minutes = int(env["response_sla_minutes"])
    if model != contract["ai_model_tier"] or minutes != contract["response_sla_minutes"]:
        die(
            "FinOps policy violation for sla_tier "
            f"{tier}: expected model {contract['ai_model_tier']} and "
            f"{contract['response_sla_minutes']} minute response SLA, "
            f"found model {model} and {minutes} minutes. "
            "Align config/tenants.yaml before triaging.",
            2,
        )
    return str(contract["priority"])


# --- Ingestion ---------------------------------------------------------------


def validate_identifier(identifier: str) -> str:
    """Reject characters that could break out of a Logs Insights string.

    The same allow-list is applied in local mode so CI exercises the check
    the AWS adapter depends on. Allowed: letters, digits, +, -, _, .
    """

    if not IDENTIFIER_PATTERN.fullmatch(identifier):
        die(
            "Identifier must be 3-64 characters and use only letters, digits, +, -, _, .",
            2,
        )
    return identifier


def load_local_events() -> list[dict[str, Any]]:
    """Read the synthetic fixture. No credentials, no network, no boto3."""

    if not FIXTURE_PATH.is_file():
        die(f"Local fixture not found: {display_path(FIXTURE_PATH)}", 4)
    try:
        payload = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    except json.JSONDecodeError as exc:
        die(f"Local fixture is not valid JSON: {exc}", 4)
    if isinstance(payload, dict) and isinstance(payload.get("events"), list):
        payload = payload["events"]
    if not isinstance(payload, list):
        die("Local fixture must be a JSON array of CloudWatch log events.", 4)
    return [event for event in payload if isinstance(event, dict)]


def parse_cw_timestamp(value: str) -> int:
    text = value.strip()
    if re.fullmatch(r"\d+", text):
        number = int(text)
        return number if number > 10_000_000_000 else number * 1000
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    if " " in text and "T" not in text:
        text = text.replace(" ", "T", 1)
    if "+" not in text[10:] and "-" not in text[10:]:
        text += "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return int(parsed.timestamp() * 1000)


def fetch_from_cloudwatch_insights(
    log_group: str,
    region: str,
    tenant_id: str,
    identifier: str,
    start_time: datetime | None = None,
    end_time: datetime | None = None,
) -> list[dict[str, Any]]:
    """Pull one tenant window from CloudWatch Logs Insights.

    Credential contract
        The client is created as boto3.client("logs", region_name=region).
        aws_access_key_id, aws_secret_access_key, and aws_session_token are
        not accepted by this function and are not read from the repo. boto3
        uses the default provider chain:

        1. The IAM role on the runtime (Lambda execution role, ECS task role,
           or EC2 instance profile). This is the production path.
        2. An ambient AWS SSO session, or a credential process already
           present in the operator environment.

    Least privilege for that role
        logs:StartQuery, logs:GetQueryResults on this log group only.
        logs:StopQuery so a query that exceeds the wait can be cancelled.
        This function does not read S3 and does not call Bedrock. The Lambda
        deployment in docs/aws_architecture.puml does those with separate
        actions (s3:GetObject, s3:PutObject, bedrock:InvokeModel).

    boto3 is imported here so --source local never requires it.
    """

    if not TENANT_PATTERN.fullmatch(tenant_id):
        die(f"tenant_id {tenant_id!r} is not safe to place in a Logs Insights query.", 2)
    validate_identifier(identifier)

    try:
        import boto3  # type: ignore[import-not-found]
    except ImportError:
        die(
            "boto3 is not installed. Use --source local for the fixture, "
            "or install boto3 on the AWS runtime that assumes the execution role.",
            4,
        )

    end_at = end_time or datetime.now(timezone.utc)
    start_at = start_time or (end_at - timedelta(hours=24))
    if start_at.tzinfo is None or end_at.tzinfo is None:
        die("CloudWatch query times must be timezone-aware.", 4)

    # strcontains is a literal substring match. Phone numbers contain '+'
    # and must not be interpreted as a regular expression.
    query = "\n".join(
        [
            "fields @timestamp, @message, @logStream",
            f'| filter strcontains(@message, "{tenant_id}") and strcontains(@message, "{identifier}")',
            "| sort @timestamp asc",
            f"| limit {INSIGHTS_LIMIT}",
        ]
    )

    client = boto3.client("logs", region_name=region)
    try:
        started = client.start_query(
            logGroupName=log_group,
            startTime=int(start_at.timestamp()),
            endTime=int(end_at.timestamp()),
            queryString=query,
        )
        query_id = started["queryId"]
        deadline = time.time() + INSIGHTS_TIMEOUT_SECONDS
        status = "Running"
        response: dict[str, Any] = {}
        while status in {"Running", "Scheduled"}:
            if time.time() > deadline:
                client.stop_query(queryId=query_id)
                die(
                    f"CloudWatch Logs Insights query {query_id} exceeded "
                    f"{INSIGHTS_TIMEOUT_SECONDS}s and was stopped.",
                    4,
                )
            time.sleep(INSIGHTS_POLL_SECONDS)
            response = client.get_query_results(queryId=query_id)
            status = str(response.get("status", "Failed"))
        if status != "Complete":
            die(f"CloudWatch Logs Insights query ended with status {status}.", 4)
    except SystemExit:
        raise
    except Exception as exc:  # boto3/botocore raise their own exception types
        die(f"CloudWatch Logs Insights request failed: {exc}", 4)

    events: list[dict[str, Any]] = []
    for index, row in enumerate(response.get("results", []), 1):
        fields = {str(cell.get("field", "")): str(cell.get("value", "")) for cell in row}
        stamp = fields.get("@timestamp", "")
        message = fields.get("@message", "")
        if not stamp or not message:
            continue
        events.append(
            {
                "eventId": f"insights-{index:04d}",
                "timestamp": parse_cw_timestamp(stamp),
                "logGroupName": log_group,
                "logStreamName": fields.get("@logStream", ""),
                "message": message,
            }
        )
    return events


def as_optional_str(value: Any) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def as_optional_int(value: Any) -> int | None:
    if isinstance(value, bool) or value is None or value == "":
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and re.fullmatch(r"-?\d+", value.strip()):
        return int(value.strip())
    return None


def event_is_error(level: str, raw_message: str, patterns: list[str]) -> bool:
    """Classify an error without treating a status poll as a new incident.

    Structured INFO and DEBUG lines often mention an earlier HTTP 502.
    They are context, not a signature. ERROR levels always count. Other
    levels count only when an environment error pattern is present, which
    is how unstructured CloudWatch text still matches.
    """

    normalized = level.upper()
    if normalized in {"INFO", "DEBUG", "TRACE"}:
        return False
    if normalized in {"ERROR", "FATAL", "CRITICAL"}:
        return True
    haystack = raw_message.lower()
    return any(str(pattern).lower() in haystack for pattern in patterns)


def normalize_event(event: dict[str, Any], patterns: list[str], index: int) -> NormalizedEvent | None:
    timestamp = event.get("timestamp")
    if isinstance(timestamp, str):
        try:
            timestamp_ms = parse_cw_timestamp(timestamp)
        except ValueError:
            return None
    elif isinstance(timestamp, (int, float)) and not isinstance(timestamp, bool):
        timestamp_ms = int(timestamp)
    else:
        return None

    message = event.get("message", "")
    if not isinstance(message, str):
        message = json.dumps(message, separators=(",", ":"), ensure_ascii=False)
    parsed: dict[str, Any] = {}
    stripped = message.strip()
    if stripped.startswith("{"):
        try:
            loaded = json.loads(stripped)
        except json.JSONDecodeError:
            loaded = None
        if isinstance(loaded, dict):
            parsed = loaded

    level = as_optional_str(parsed.get("level")) or "INFO"
    if "level" not in parsed and re.search(r"\bERROR\b", message):
        level = "ERROR"

    return NormalizedEvent(
        event_id=as_optional_str(event.get("eventId")) or f"evt-{index:04d}",
        timestamp_ms=timestamp_ms,
        log_group=as_optional_str(event.get("logGroupName")) or "",
        log_stream=as_optional_str(event.get("logStreamName")) or "",
        raw_message=message,
        level=level,
        tenant_id=as_optional_str(parsed.get("tenant_id")) or "",
        order_id=as_optional_str(parsed.get("order_id")),
        subscriber_id=as_optional_str(parsed.get("subscriber_id")),
        msisdn=as_optional_str(parsed.get("msisdn")),
        payment_id=as_optional_str(parsed.get("payment_id")),
        trace_id=as_optional_str(parsed.get("trace_id")),
        service=as_optional_str(parsed.get("service")),
        operation=as_optional_str(parsed.get("operation")),
        order_state=as_optional_str(parsed.get("order_state")),
        status_code=as_optional_int(parsed.get("status_code")),
        error_class=as_optional_str(parsed.get("error_class")),
        result=as_optional_str(parsed.get("result")),
        detail=as_optional_str(parsed.get("detail")),
        is_error=event_is_error(level, message, patterns),
    )


def is_phone_query(identifier: str) -> bool:
    return bool(re.fullmatch(r"\+?\d{7,15}", identifier))


def digits_only(value: str) -> str:
    return re.sub(r"\D", "", value)


def match_identifier(event: NormalizedEvent, identifier: str) -> str | None:
    """Return which business key matched, or None when the line is out of scope."""

    phone_query = is_phone_query(identifier)
    folded = identifier.casefold()
    for field in ID_FIELDS:
        value = getattr(event, field)
        if not value:
            continue
        if phone_query and field == "msisdn" and digits_only(value) == digits_only(identifier):
            return field
        if not phone_query and value.casefold() == folded:
            return field

    if phone_query:
        return None
    if re.search(
        rf"(?<![A-Za-z0-9]){re.escape(identifier)}(?![A-Za-z0-9])",
        event.raw_message,
        re.IGNORECASE,
    ):
        return "message_text"
    return None


def select_events(
    events: list[NormalizedEvent],
    env: dict[str, Any],
    identifier: str,
) -> tuple[list[NormalizedEvent], str | None]:
    """Keep one tenant and one identifier. Log group is checked so a copied tenant_id cannot cross groups."""

    tenant_id = str(env["tenant_id"])
    log_group = str(env["log_group"])
    matched: list[NormalizedEvent] = []
    match_type: str | None = None
    for event in events:
        tenant = event.tenant_id or (tenant_id if event.log_group == log_group else "")
        if tenant != tenant_id or event.log_group != log_group:
            continue
        kind = match_identifier(event, identifier)
        if kind is None:
            continue
        matched.append(event)
        if match_type is None:
            match_type = kind
    matched.sort(key=lambda item: (item.timestamp_ms, item.event_id))
    return matched, match_type


# --- Compression -------------------------------------------------------------


def to_iso(timestamp_ms: int) -> str:
    moment = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
    return moment.strftime("%Y-%m-%dT%H:%M:%S.") + f"{moment.microsecond // 1000:03d}Z"


def estimate_tokens(num_bytes: int) -> int:
    """Approximate input tokens at 4 UTF-8 bytes each. This is a budget check, not a bill."""

    if num_bytes <= 0:
        return 0
    return math.ceil(num_bytes / 4)


def compact_len(payload: dict[str, Any]) -> int:
    encoded = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    return len(encoded)


def signature_of(event: NormalizedEvent) -> str:
    """Stable 24h dedup key.

    Trace id, attempt number, and timestamp are omitted. Two HTTP 502
    timeouts from the same operation are one signature even when they were
    logged hours apart with different request ids.
    """

    status = "-" if event.status_code is None else str(event.status_code)
    parts = (
        event.level.upper(),
        status,
        event.error_class or "-",
        event.service or "-",
        event.operation or "-",
    )
    return "|".join(parts)


def summarize(event: NormalizedEvent) -> str:
    """One short line for the model. The verbose CloudWatch body stays out."""

    if event.is_error:
        status = f" HTTP {event.status_code}" if event.status_code is not None else ""
        text = (
            f"{event.error_class or 'Error'}{status} from "
            f"{event.service or 'unknown-service'} during "
            f"{event.operation or 'unknown-operation'}"
        )
    else:
        text = f"{event.service or 'subscription-hub'} {event.operation or 'event'}"
        extra = event.detail or event.result or event.order_state or ""
        if extra:
            text = f"{text}: {extra}"
    if len(text) > 160:
        return text[:157] + "..."
    return text


def context_line(event: NormalizedEvent) -> dict[str, Any]:
    line: dict[str, Any] = {
        "at": to_iso(event.timestamp_ms),
        "level": event.level.upper(),
        "service": event.service,
        "operation": event.operation,
        "summary": summarize(event),
    }
    if event.order_state:
        line["order_state"] = event.order_state
    if event.result:
        line["result"] = event.result
    if event.status_code is not None:
        line["status_code"] = event.status_code
    if event.error_class:
        line["error_class"] = event.error_class
    if event.trace_id:
        line["trace_id"] = event.trace_id
    return line


def execution_window(matched: list[NormalizedEvent], latest: NormalizedEvent) -> list[NormalizedEvent]:
    """Prefer the latest error's trace. Fall back to a few minutes around it.

    Dedup does not delete this window. A retry loop can contain two errors
    and a warning, and the operator needs those steps. Older copies of the
    same signature stay in the 24h rollup as a count.
    """

    if latest.trace_id:
        window = [
            event
            for event in matched
            if event.trace_id == latest.trace_id and abs(event.timestamp_ms - latest.timestamp_ms) <= TRACE_WINDOW_MS
        ]
        if len(window) >= 2:
            return window
    return [
        event
        for event in matched
        if latest.timestamp_ms - 180_000 <= event.timestamp_ms <= latest.timestamp_ms + 30_000
    ]


def dedup_signatures(errors: list[NormalizedEvent], latest: NormalizedEvent) -> list[dict[str, Any]]:
    grouped: dict[str, list[NormalizedEvent]] = {}
    for event in errors:
        grouped.setdefault(signature_of(event), []).append(event)

    latest_key = signature_of(latest)
    rows: list[dict[str, Any]] = []
    for key, members in grouped.items():
        members.sort(key=lambda item: item.timestamp_ms)
        sample = members[-1]
        rows.append(
            {
                "signature": key,
                "is_latest": key == latest_key,
                "count_24h": len(members),
                "first_seen": to_iso(members[0].timestamp_ms),
                "last_seen": to_iso(members[-1].timestamp_ms),
                "service": sample.service,
                "operation": sample.operation,
                "error_class": sample.error_class,
                "status_code": sample.status_code,
                "sample": summarize(sample),
            }
        )
    rows.sort(key=lambda row: (not row["is_latest"], -row["count_24h"], row["signature"]))
    return rows


def unique_values(events: list[NormalizedEvent], field: str) -> list[str]:
    found: list[str] = []
    for event in events:
        value = getattr(event, field)
        if value and value not in found:
            found.append(value)
    return found


def payment_in_window(window: list[NormalizedEvent]) -> str:
    for event in window:
        if (
            event.operation == "AuthorizePayment"
            and event.level.upper() == "INFO"
            and (event.result or "").lower() == "authorized"
        ):
            return "authorized"
    return "not observed in the execution window"


def last_order_state(window: list[NormalizedEvent]) -> str | None:
    for event in reversed(window):
        if event.order_state:
            return event.order_state
    return None


def build_llm_payload(
    env: dict[str, Any],
    customer: str,
    environment: str,
    priority: str,
    identifier: str,
    match_type: str,
    related: dict[str, list[str]],
    latest: NormalizedEvent | None,
    signatures: list[dict[str, Any]],
    window: list[NormalizedEvent],
    payment_state: str,
) -> dict[str, Any]:
    """The object whose compact JSON is the compressed-byte measurement.

    It is also the prompt body a Lambda would hand to Bedrock. FinOps stats
    stay on the audit document so the model is not asked to grade its own bill.
    """

    payload: dict[str, Any] = {
        "product": PRODUCT,
        "customer": customer,
        "environment": environment,
        "tenant_id": env["tenant_id"],
        "region": env["region"],
        "sla_tier": env["sla_tier"],
        "priority": priority,
        "response_sla_minutes": int(env["response_sla_minutes"]),
        "model_tier": env["ai_model_tier"],
        "identifier": identifier,
        "identifier_type": match_type,
        "related_ids": {key: values[0] for key, values in related.items() if values},
        "latest_error_at": to_iso(latest.timestamp_ms) if latest else None,
        "payment_in_window": payment_state,
        "order_state_after": last_order_state(window),
        "dedup_rule": "Identical error signatures in the 24h ending at the latest error are counted once.",
        "context_rule": "Same trace_id as the latest error, kept only when it falls inside 5 minutes.",
        "signatures_24h": [
            {
                "signature": row["signature"],
                "count_24h": row["count_24h"],
                "first_seen": row["first_seen"],
                "last_seen": row["last_seen"],
                "sample": row["sample"],
            }
            for row in signatures
        ],
        "execution_context": [context_line(event) for event in window],
        "instruction": (
            "Triage this subscription-hub packet using only the signatures and execution context. "
            "Name the failing dependency, whether payment succeeded, the customer impact, and the "
            "next operator action. Do not invent log lines or restate healthy traffic."
        ),
    }
    return payload


def fit_window(
    window: list[NormalizedEvent],
    max_events: int,
    token_budget: int,
    build_payload,
) -> tuple[list[NormalizedEvent], dict[str, Any], int]:
    """Drop the oldest context lines until the packet fits the tier budget.

    The latest lines are the ones next to the failure, so trimming starts at
    the front of the window. A one-line window is kept even if it is over
    budget; the audit flag then says the budget was missed.
    """

    fitted = list(window[-max_events:]) if max_events > 0 else list(window)
    payload = build_payload(fitted)
    budget_bytes = token_budget * 4
    while len(fitted) > 1 and compact_len(payload) > budget_bytes:
        fitted = fitted[1:]
        payload = build_payload(fitted)
    return fitted, payload, compact_len(payload)


def build_result(
    *,
    source: str,
    customer: str,
    environment: str,
    env: dict[str, Any],
    priority: str,
    identifier: str,
    match_type: str,
    ingested: list[NormalizedEvent],
    matched: list[NormalizedEvent],
) -> dict[str, Any]:
    errors = [event for event in matched if event.is_error]
    latest = max(errors, key=lambda event: event.timestamp_ms) if errors else None
    if latest is None:
        window = matched[-min(len(matched), int(env["max_context_events"])) :]
        signatures: list[dict[str, Any]] = []
        status = "no_error_in_lookback"
        context_rule_hit = "no error; last matched lines kept for the operator"
    else:
        lookback_start = latest.timestamp_ms - LOOKBACK_MS
        errors_24h = [event for event in errors if lookback_start <= event.timestamp_ms <= latest.timestamp_ms]
        window = execution_window(matched, latest)
        signatures = dedup_signatures(errors_24h, latest)
        status = "error_window_ready"
        context_rule_hit = "trace window around the latest error"

    related = {field: unique_values(matched, field) for field in ID_FIELDS}
    payment_state = payment_in_window(window)
    primary = next((row for row in signatures if row["is_latest"]), None)

    def assemble(current_window: list[NormalizedEvent]) -> dict[str, Any]:
        return build_llm_payload(
            env,
            customer,
            environment,
            priority,
            identifier,
            match_type,
            related,
            latest,
            signatures,
            current_window,
            payment_state,
        )

    window, llm_payload, compressed_bytes = fit_window(
        window,
        int(env["max_context_events"]),
        int(env["token_budget"]),
        assemble,
    )
    raw_bytes = sum(len(event.raw_message.encode("utf-8")) for event in matched)
    reduction = round((raw_bytes - compressed_bytes) / raw_bytes * 100, 1) if raw_bytes else 0.0
    tokens_raw = estimate_tokens(raw_bytes)
    tokens_compressed = estimate_tokens(compressed_bytes)

    if primary is None:
        observed = "No error signature in the matched lookback."
        failing = None
    else:
        observed = (
            f"{primary['error_class']} HTTP {primary['status_code']} on "
            f"{primary['service']} {primary['operation']}, "
            f"{primary['count_24h']} time(s) in 24h across {len(signatures)} signature(s)."
        )
        failing = {
            "service": primary["service"],
            "operation": primary["operation"],
            "error_class": primary["error_class"],
            "status_code": primary["status_code"],
            "recurrence_24h": primary["count_24h"],
        }

    return {
        "schema_version": 1,
        "artifact": "rca_packet",
        "brief_source": "deterministic_extract",
        "llm_invocation": "not_called_by_local_cli",
        "product": PRODUCT,
        "customer": customer,
        "environment": environment,
        "tenant_id": env["tenant_id"],
        "region": env["region"],
        "log_group": env["log_group"],
        "source": source,
        "sla": {
            "tier": env["sla_tier"],
            "priority": priority,
            "response_sla_minutes": int(env["response_sla_minutes"]),
            "ai_model_tier": env["ai_model_tier"],
            "token_budget": int(env["token_budget"]),
            "max_context_events": int(env["max_context_events"]),
            "routing_reason": (
                f"{env['sla_tier']} routes to {env['ai_model_tier']} with a "
                f"{int(env['response_sla_minutes'])}-minute response clock and a "
                f"{int(env['token_budget'])}-token ceiling on the compressed packet."
            ),
        },
        "query": {
            "identifier": identifier,
            "identifier_type": match_type,
            "order_id": related["order_id"],
            "subscriber_id": related["subscriber_id"],
            "msisdn": related["msisdn"],
            "payment_id": related["payment_id"],
        },
        "incident": {
            "status": status,
            "context_selection": context_rule_hit,
            "latest_error_at": to_iso(latest.timestamp_ms) if latest else None,
            "window_start": to_iso(window[0].timestamp_ms) if window else None,
            "window_end": to_iso(window[-1].timestamp_ms) if window else None,
            "observed": observed,
            "failing_dependency": failing,
        },
        "triage_brief": {
            "status": status,
            "observed": observed,
            "payment_in_window": payment_state,
            "order_state_after": last_order_state(window),
            "distinct_signatures_24h": len(signatures),
            "priority": priority,
            "model_route": env["ai_model_tier"],
            "response_sla_minutes": int(env["response_sla_minutes"]),
        },
        "deduplicated_signatures": signatures,
        "execution_context": [context_line(event) for event in window],
        "llm_payload": llm_payload,
        "finops": {
            "raw_bytes": raw_bytes,
            "compressed_bytes": compressed_bytes,
            "reduction_percent": reduction,
            "ingested_events": len(ingested),
            "matched_events": len(matched),
            "excluded_events": len(ingested) - len(matched),
            "error_events_24h": sum(row["count_24h"] for row in signatures),
            "unique_signatures_24h": len(signatures),
            "execution_context_events": len(window),
            "estimated_input_tokens_raw": tokens_raw,
            "estimated_input_tokens_compressed": tokens_compressed,
            "token_budget": int(env["token_budget"]),
            "within_token_budget": tokens_compressed <= int(env["token_budget"]),
            "model_routed_to": env["ai_model_tier"],
            "bytes_per_token_assumption": 4,
            "comparison": (
                "raw_bytes is the UTF-8 size of identifier-matched CloudWatch messages. "
                "compressed_bytes is the UTF-8 size of llm_payload as compact JSON. "
                "reduction_percent is the share of that matched text kept out of the prompt. "
                "Events from other tenants are excluded before this comparison."
            ),
        },
    }


def render_report(result: dict[str, Any]) -> str:
    finops = result["finops"]
    sla = result["sla"]
    incident = result["incident"]
    query = result["query"]
    rows = [
        ("source", result["source"]),
        ("customer", f"{result['customer']} / {result['environment']}"),
        ("tenant_id", result["tenant_id"]),
        ("region", result["region"]),
        ("identifier", f"{query['identifier']} ({query['identifier_type']})"),
        (
            "sla_tier",
            f"{sla['tier']}  {sla['priority']}  response SLA {sla['response_sla_minutes']} min",
        ),
        ("model route", sla["ai_model_tier"]),
        ("ingested", f"{finops['ingested_events']} events"),
        (
            "matched",
            f"{finops['matched_events']} events  ({finops['excluded_events']} excluded by tenant or id)",
        ),
        (
            "dedup",
            f"{finops['error_events_24h']} errors -> {finops['unique_signatures_24h']} signatures in 24h",
        ),
        ("context", f"{finops['execution_context_events']} events"),
        ("latest error", incident["latest_error_at"] or "none"),
        ("observed", incident["observed"]),
        ("payment", result["triage_brief"]["payment_in_window"]),
        ("raw bytes", f"{finops['raw_bytes']:,}"),
        ("compressed bytes", f"{finops['compressed_bytes']:,}"),
        ("reduction", f"{finops['reduction_percent']:.1f}%"),
        (
            "est. tokens",
            f"{finops['estimated_input_tokens_raw']:,} -> {finops['estimated_input_tokens_compressed']:,}",
        ),
        ("token budget", f"{finops['token_budget']:,}  within budget: {str(finops['within_token_budget']).lower()}"),
        ("wrote", display_path(OUTPUT_PATH)),
    ]
    width = max(len(label) for label, _ in rows)
    lines = ["subscription-hub deterministic log compressor", ""]
    lines.extend(f"  {label:<{width}}  {value}" for label, value in rows)
    return "\n".join(lines)


def write_result(result: dict[str, Any]) -> None:
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    OUTPUT_PATH.write_text(json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def ingest(source: str, env: dict[str, Any], identifier: str) -> list[dict[str, Any]]:
    if source == "local":
        return load_local_events()
    if source == "aws":
        return fetch_from_cloudwatch_insights(
            log_group=str(env["log_group"]),
            region=str(env["region"]),
            tenant_id=str(env["tenant_id"]),
            identifier=identifier,
        )
    die(f"Unsupported source '{source}'. Choose local or aws.", 2)
    return []


def run(customer: str, environment: str, identifier: str, source: str) -> int:
    validate_identifier(identifier)
    env = resolve_environment(load_config(), customer, environment)
    priority = enforce_tier_policy(env)
    patterns = [str(pattern) for pattern in env["error_patterns"]]
    raw_events = ingest(source, env, identifier)
    normalized: list[NormalizedEvent] = []
    for index, event in enumerate(raw_events, 1):
        parsed = normalize_event(event, patterns, index)
        if parsed is not None:
            normalized.append(parsed)

    matched, match_type = select_events(normalized, env, identifier)
    if not matched or match_type is None:
        die(
            "No log events matched "
            f"tenant {env['tenant_id']} ({customer}/{environment}) and identifier {identifier}. "
            "The previous RCA artifact was left unchanged.",
            3,
        )

    result = build_result(
        source=source,
        customer=customer,
        environment=environment,
        env=env,
        priority=priority,
        identifier=identifier,
        match_type=match_type,
        ingested=normalized,
        matched=matched,
    )
    write_result(result)
    print(render_report(result))
    return 0


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compress multi-tenant subscription-hub logs into an SLA-routed RCA packet.",
        epilog=EPILOG,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--customer", required=True, help="Customer key in config/tenants.yaml.")
    parser.add_argument("--env", required=True, dest="environment", help="Environment key, such as prod or uat.")
    parser.add_argument(
        "--id",
        required=True,
        dest="identifier",
        help="order_id, subscriber_id, msisdn, or payment_id.",
    )
    parser.add_argument(
        "--source",
        choices=("local", "aws"),
        default="local",
        help="local reads the synthetic fixture (default). aws uses ambient IAM credentials.",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    return run(args.customer, args.environment, args.identifier, args.source)


if __name__ == "__main__":
    sys.exit(main())
