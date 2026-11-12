"""Strict v2 HTTP delivery; only a verified durable receipt acknowledges a batch."""

from __future__ import annotations

import asyncio
import hashlib
import math
import random
import re
import time
from email.utils import parsedate_to_datetime
from typing import Any, Callable
from urllib.parse import urlsplit
from uuid import uuid4

import httpx

from .v2_codec import PROTOCOL, canonical_bytes, parse_json

MAX_INTEGER = 2**53 - 1
SMALL_BYTES = 1024 * 1024
PART_BYTES = 256 * 1024
MAX_BATCH_BYTES = 64 * 1024 * 1024
MAX_PARTS = 256
DATA_CONNECTIONS = 2  # One request budget for each independently bounded upload lane.
_HEADER = re.compile(r"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
_RESERVED_HEADERS = {
    "host", "content-length", "content-type", "transfer-encoding", "connection",
    "content-encoding", "expect", "x-telemetry-owner", "x-telemetry-writer",
    "x-telemetry-fence",
}


class DeliveryError(Exception):
    """A bounded diagnostic code, never an HTTP body, URL, header or exception text."""

    def __init__(
        self, code: str, *, retry_after_seconds: float = 0,
        held: bool = False, auth: bool = False, fenced: bool = False,
    ) -> None:
        """Describe the next state without retaining potentially secret response data."""
        super().__init__(code)
        self.code = code
        self.retry_after_seconds = retry_after_seconds
        self.held = held
        self.auth = auth
        self.fenced = fenced


def valid_int(value: Any, minimum: int = 0) -> bool:
    """Exclude bool and values outside the interoperable JSON integer range."""
    return type(value) is int and minimum <= value <= MAX_INTEGER


def server_base(value: str) -> str:
    """Accept an origin or reverse-proxy prefix, never query/auth/fragment URLs."""
    try:
        parts = urlsplit(value)
        if (
            parts.scheme not in ("http", "https") or not parts.hostname
            or parts.username is not None or parts.password is not None
            or parts.query or parts.fragment or "\\" in value
            or any(ord(c) < 33 or ord(c) > 126 for c in value)
            or any(p in (".", "..") for p in parts.path.split("/"))
        ):
            raise ValueError
        if parts.scheme == "http" and parts.hostname not in ("localhost", "127.0.0.1", "::1"):
            raise ValueError
        # Validate the port without ever including the input URL in errors.
        _ = parts.port
    except (TypeError, ValueError):
        raise DeliveryError("invalid_server_url", held=True) from None
    return value.rstrip("/")


def auth_headers(name: str, token: str) -> dict[str, str]:
    """Validate exactly one credential header; missing credentials pause outbound work."""
    if not token:
        raise DeliveryError("credentials_missing", auth=True)
    if (
        not _HEADER.fullmatch(name) or name.lower() in _RESERVED_HEADERS
        or len(token) > 8192 or any(ord(c) < 32 or ord(c) > 126 for c in token)
    ):
        raise DeliveryError("credentials_invalid", auth=True)
    return {name: token}


def retry_delay(
    attempt: int, retry_after_seconds: float = 0, *, base: float = 1,
    maximum: float = 60, jitter: Callable[[], float] = random.random,
) -> float:
    """Short capped exponential jitter, respecting a larger server Retry-After."""
    delay = min(maximum, base * (2 ** min(max(attempt - 1, 0), 20)))
    return max(delay * (0.5 + 0.5 * jitter()), retry_after_seconds)


def parse_retry_after(value: str | None, now: float) -> float:
    """Parse delta seconds or HTTP-date without retaining arbitrary response text."""
    if not value or len(value) > 128:
        return 0
    try:
        delay = float(value) if value.isdigit() else parsedate_to_datetime(value).timestamp() - now
    except (ValueError, TypeError, OverflowError):
        return 0
    if not math.isfinite(delay):
        return 0
    return min(max(0, delay), max(0, (MAX_INTEGER - int(now * 1000) - 1000) / 1000))


def response_object(response: httpx.Response) -> dict[str, Any]:
    """Read bounded JSON with duplicate-key/non-finite rejection, never HTML."""
    if (
        len(response.content) > 64 * 1024
        or response.headers.get("content-type", "").split(";", 1)[0].strip().lower()
        != "application/json"
    ):
        raise DeliveryError("invalid_response")
    try:
        value = parse_json(response.content)
    except (ValueError, TypeError, RecursionError):
        raise DeliveryError("invalid_response") from None
    if not isinstance(value, dict):
        raise DeliveryError("invalid_response")
    return value


def check_http(response: httpx.Response, now: float) -> None:
    """Classify errors before parsing successful protocol replies."""
    status = response.status_code
    if status in (200, 201):
        return
    retry_after = parse_retry_after(response.headers.get("retry-after"), now)
    if status in (401, 403):
        raise DeliveryError("credentials_rejected", auth=True)
    if status == 409:
        code = None
        try:
            body = response_object(response)
            detail = body.get("detail")
            error = body.get("error")
            code = error.get("code") if isinstance(error, dict) else error or body.get("code")
            if isinstance(detail, dict):
                code = detail.get("code") or detail.get("error") or code
            elif isinstance(detail, str):
                code = detail
        except DeliveryError:
            pass
        if code in ("writer_fenced", "server_fenced"):
            raise DeliveryError("server_fenced", held=True, fenced=True)
        raise DeliveryError("http_409", held=True)
    if status in (410, 413, 422):
        raise DeliveryError(f"http_{status}", held=True)
    raise DeliveryError(f"http_{status}", retry_after_seconds=retry_after)


class V2Transport:
    """Two data connections and one boot writer; no implicit retry or v1 fallback."""

    def __init__(
        self, server_url: str, *, auth_header_name: str = "X-Api-Key",
        auth_token: str = "", writer_id: str | None = None,
        timeout_seconds: float = 10, client: httpx.AsyncClient | None = None,
        auxiliary_client: httpx.AsyncClient | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Configure only; constructing the transport never opens a database."""
        self.base_url = server_base(server_url)
        self.writer_id = writer_id or str(uuid4())
        self._auth_name = auth_header_name
        self._auth_token = auth_token
        self._timeout = min(10.0, max(0.01, timeout_seconds))
        self._clock = clock
        self._client = client
        self._auxiliary_client = auxiliary_client
        self._auxiliary_semaphore = asyncio.Semaphore(1)
        self._capabilities: dict[str, Any] | None = None
        self._capabilities_at = 0.0
        self._capabilities_lock = asyncio.Lock()
        self._semaphore = asyncio.Semaphore(DATA_CONNECTIONS)
        self._identity: dict[str, Any] | None = None
        self._term: int | None = None
        self._limits: dict[str, int] = {}
        self.pause_reason: str | None = None
        self.last_error: str | None = None

    @property
    def registered(self) -> bool:
        """Whether a validated registration installed a writer term."""
        return self._term is not None

    @property
    def identity(self) -> dict[str, Any] | None:
        """Private registration identity for heartbeat, never a public status payload."""
        return dict(self._identity) if self._identity is not None else None

    def writer_headers(self) -> dict[str, str]:
        """Generate headers only at the network boundary; callers must not log them."""
        if self.pause_reason:
            raise DeliveryError(
                self.pause_reason, held=self.pause_reason == "server_fenced",
                fenced=self.pause_reason == "server_fenced",
                auth=self.pause_reason != "server_fenced",
            )
        result = auth_headers(self._auth_name, self._auth_token)
        if not self._identity or self._term is None:
            raise DeliveryError("registration_required")
        return {
            **result, "X-Telemetry-Owner": self._identity["owner_token"],
            "X-Telemetry-Writer": self.writer_id, "X-Telemetry-Fence": str(self._term),
        }

    def note_error(self, error: DeliveryError) -> None:
        """Share credential/fencing pauses between independent HTTP channels."""
        self.last_error = error.code
        if error.fenced or (error.auth and self.pause_reason != "server_fenced"):
            self.pause_reason = error.code

    def resume_credentials(self) -> bool:
        """An explicit operator action can retry credentials, but cannot unfence a writer."""
        if self.pause_reason == "server_fenced":
            return False
        self.pause_reason = None
        return True

    def status(self) -> dict[str, Any]:
        """Return only safe connection state; no URL, token, owner, writer or nonce."""
        return {
            "registered": self.registered, "paused": self.pause_reason is not None,
            "pause_reason": self.pause_reason, "last_error": self.last_error,
        }

    async def _request(
        self, method: str, path: str, *, body: bytes, registration: bool = False,
        binary: bool = False, auxiliary: bool = False,
    ) -> dict[str, Any]:
        """Apply a total deadline including semaphore, headers, connect and body reads."""
        try:
            async with asyncio.timeout(self._timeout):
                async with self._auxiliary_semaphore if auxiliary else self._semaphore:
                    if auxiliary and self.pause_reason:
                        self.writer_headers()  # 只触发共享暂停，不绕过fencing。
                    client = self._auxiliary_client if auxiliary else self._client
                    if client is None:
                        connections = 1 if auxiliary else DATA_CONNECTIONS
                        client = httpx.AsyncClient(
                            timeout=self._timeout, follow_redirects=False, trust_env=False,
                            limits=httpx.Limits(
                                max_connections=connections,
                                max_keepalive_connections=connections,
                            ),
                        )
                        if auxiliary:
                            self._auxiliary_client = client
                        else:
                            self._client = client
                    headers = (
                        auth_headers(self._auth_name, self._auth_token)
                        if registration else self.writer_headers()
                    )
                    headers["Content-Type"] = "application/octet-stream" if binary else "application/json"
                    async with client.stream(
                        method, self.base_url + path, headers=headers, content=body,
                        follow_redirects=False,
                    ) as response:
                        if response.status_code in (401, 403):
                            raise DeliveryError("credentials_rejected", auth=True)
                        chunks = bytearray()
                        async for chunk in response.aiter_bytes():
                            chunks.extend(chunk)
                            if len(chunks) > 64 * 1024:
                                raise DeliveryError("invalid_response")
                        # Bounded response materialization keeps status/JSON checks testable.
                        reply = httpx.Response(
                            response.status_code,
                            headers={key: value for key, value in response.headers.items() if key.lower() in ("content-type", "retry-after")},
                            content=bytes(chunks),
                        )
                    check_http(reply, self._clock())
                    return response_object(reply)
        except DeliveryError as exc:
            self.note_error(exc)
            raise
        except (TimeoutError, httpx.TimeoutException):
            raise DeliveryError("request_timeout") from None
        except (httpx.HTTPError, OSError, ValueError):
            raise DeliveryError("network_error") from None

    async def capabilities(self, *, refresh: bool = False) -> dict[str, Any]:
        """有界缓存接收端扩展能力；不支持时不猜测或降级新载荷。"""
        if self.pause_reason:
            self.writer_headers()
        async with self._capabilities_lock:
            if (not refresh and self._capabilities is not None
                    and 0 <= self._clock() - self._capabilities_at < 60):
                return dict(self._capabilities)
            reply = await self._request(
                "GET", "/ingest/v2/capabilities", body=b"",
                registration=True, auxiliary=True,
            )
            if reply.get("protocol") != PROTOCOL:
                raise DeliveryError("capabilities_invalid")
            self._capabilities = dict(reply)
            self._capabilities_at = self._clock()
            return dict(reply)

    async def send_observation(self, envelope: dict[str, Any]) -> dict[str, Any]:
        """独立非计费通道；只接受身份/摘要精确匹配的持久回执。"""
        capability = (await self.capabilities()).get("observations")
        record = envelope.get("observation")
        if (
            not isinstance(capability, dict) or capability.get("enabled") is not True
            or capability.get("billing") is not False
            or not isinstance(capability.get("kinds"), list)
            or not valid_int(capability.get("max_request_bytes"), 1)
        ):
            raise DeliveryError("observations_unsupported", retry_after_seconds=60)
        if (
            set(envelope) != {"protocol", "observation", "payload_sha256"}
            or envelope["protocol"] != PROTOCOL or not isinstance(record, dict)
            or record.get("kind") not in capability["kinds"]
            or not isinstance(record.get("observation_id"), str)
            or hashlib.sha256(canonical_bytes(record)).hexdigest() != envelope["payload_sha256"]
        ):
            raise DeliveryError("local_observation_invalid", held=True)
        raw = canonical_bytes(envelope)
        if len(raw) > min(SMALL_BYTES, capability["max_request_bytes"]):
            raise DeliveryError("observation_too_large", held=True)
        reply = await self._request(
            "POST", "/ingest/v2/observations", body=raw,
            registration=True, auxiliary=True,
        )
        if (
            set(reply) != {"protocol", "observation_id", "payload_sha256", "status", "billing"}
            or reply.get("protocol") != PROTOCOL
            or reply.get("observation_id") != record["observation_id"]
            or reply.get("payload_sha256") != envelope["payload_sha256"]
            or reply.get("status") not in ("stored", "already_stored")
            or reply.get("billing") is not False
        ):
            raise DeliveryError("observation_receipt_invalid")
        return reply

    async def register(self, identity: dict[str, Any]) -> dict[str, Any]:
        """Retry registration with the same owner/writer, never manufacture a new writer."""
        if self.pause_reason:
            self.writer_headers()
        body = {
            "protocol": PROTOCOL, "stream_id": identity["stream_id"],
            "source_epoch": identity["source_epoch"], "anchor": identity["anchor"],
            "window_seconds": 300, "writer_id": self.writer_id,
            "owner_token": identity["owner_token"],
        }
        reply = await self._request("POST", "/ingest/v2/streams", body=canonical_bytes(body), registration=True)
        for key in ("protocol", "stream_id", "source_epoch", "anchor", "window_seconds", "writer_id"):
            if type(reply.get(key)) is not type(body[key]) or reply.get(key) != body[key]:
                raise DeliveryError("registration_mismatch")
        if (
            not valid_int(reply.get("fence_term"), 1)
            or not valid_int(reply.get("next_expected_seq"))
            or not valid_int(reply.get("applied_through_seq"), -1)
            or not isinstance(reply.get("limits"), dict)
        ):
            raise DeliveryError("registration_mismatch")
        if self._term is not None and reply["fence_term"] != self._term:
            error = DeliveryError("server_fenced", held=True, fenced=True)
            self.note_error(error)
            raise error
        limit_names = ("single_bytes", "part_bytes", "max_content_bytes", "max_parts", "manifest_bytes")
        limits = reply["limits"]
        if any(key in limits and not valid_int(limits[key], 1) for key in limit_names):
            raise DeliveryError("registration_limits_invalid")
        self._identity = dict(identity)
        self._term = reply["fence_term"]
        self._limits = {key: limits[key] for key in limit_names if key in limits}
        self.last_error = None
        return reply

    @staticmethod
    def validate_ack(reply: dict[str, Any], batch: dict[str, Any]) -> dict[str, Any]:
        """Require the complete receipt shape and exact typed batch identity/hash."""
        expected = {
            "protocol": PROTOCOL, "stream_id": batch["stream_id"], "seq": batch["seq"],
            "batch_id": batch["batch_id"], "payload_sha256": batch["payload_sha256"],
        }
        if (
            any(type(reply.get(k)) is not type(v) or reply.get(k) != v for k, v in expected.items())
            or reply.get("status") not in ("stored", "already_stored")
            or reply.get("ordering_state") not in ("applied", "waiting_predecessor", "pending_apply")
            or not valid_int(reply.get("applied_through_seq"), -1)
            or "missing_expected_seq" not in reply
            or (reply["missing_expected_seq"] is not None and not valid_int(reply["missing_expected_seq"]))
        ):
            raise DeliveryError("receipt_mismatch")
        return {key: reply[key] for key in (
            *expected, "status", "ordering_state", "applied_through_seq", "missing_expected_seq",
        )}

    async def upload(self, batch: dict[str, Any]) -> dict[str, Any]:
        """Send frozen canonical bytes directly or as deterministic parts, then validate ACK."""
        raw = batch["content_bytes"]
        if (
            not isinstance(raw, bytes)
            or hashlib.sha256(raw).hexdigest() != batch["payload_sha256"]
            or not self._identity or batch["stream_id"] != self._identity["stream_id"]
            or not valid_int(batch["seq"])
            or batch["batch_id"] != f"{batch['stream_id']}:{batch['seq']}"
        ):
            raise DeliveryError("local_batch_invalid", held=True)
        if len(raw) > min(MAX_BATCH_BYTES, self._limits.get("max_content_bytes", MAX_BATCH_BYTES)):
            raise DeliveryError("batch_too_large", held=True)
        # 仅为新长身份协商能力；发送仍使用原始冻结bytes，不重编码。
        try:
            records = parse_json(raw)["payload"]["request_records"]
            extended = max((len(record.get(field) or "") for record in records
                            for field in ("model_id", "model_name")), default=0)
            needs_extension = any(
                len(record.get("model_id") or "") > 1024
                or len(record.get("model_name") or "") > 256 for record in records
            )
        except (KeyError, TypeError, ValueError):
            raise DeliveryError("local_batch_invalid", held=True) from None
        if needs_extension:
            maximum = (await self.capabilities()).get("model_identity_max_chars")
            if not valid_int(maximum, 1) or maximum < extended:
                raise DeliveryError("receiver_identity_capability_required", retry_after_seconds=60)
        # The envelope wraps the exact stored bytes, avoiding parse/re-encode on retries.
        envelope = b'{"content":' + raw + b',"payload_sha256":' + canonical_bytes(batch["payload_sha256"]) + b'}'
        if len(envelope) <= min(SMALL_BYTES, self._limits.get("single_bytes", SMALL_BYTES)):
            reply = await self._request("POST", "/ingest/v2/batches", body=envelope)
        else:
            size = min(PART_BYTES, self._limits.get("part_bytes", PART_BYTES))
            parts = [raw[start:start + size] for start in range(0, len(raw), size)]
            if len(parts) > min(MAX_PARTS, self._limits.get("max_parts", MAX_PARTS)):
                raise DeliveryError("batch_too_large", held=True)
            path = f"/ingest/v2/streams/{batch['stream_id']}/batches/{batch['seq']}"
            manifest = {
                "protocol": PROTOCOL, "stream_id": batch["stream_id"], "seq": batch["seq"],
                "batch_id": batch["batch_id"], "payload_sha256": batch["payload_sha256"],
                "content_bytes": len(raw),
                "part_sha256": [hashlib.sha256(part).hexdigest() for part in parts],
                "part_bytes": [len(part) for part in parts],
            }
            manifest_raw = canonical_bytes(manifest)
            if len(manifest_raw) > min(32 * 1024, self._limits.get("manifest_bytes", 32 * 1024)):
                raise DeliveryError("manifest_too_large", held=True)
            await self._request("PUT", path + "/manifest", body=manifest_raw)
            for index, part in enumerate(parts):
                await self._request("PUT", f"{path}/parts/{index}", body=part, binary=True)
            reply = await self._request("POST", path + "/commit", body=canonical_bytes({"payload_sha256": batch["payload_sha256"]}))
        receipt = self.validate_ack(reply, batch)
        self.last_error = None
        return receipt

    async def receipt(self, batch: dict[str, Any]) -> dict[str, Any]:
        """Read a durable receipt for reconciliation; incomplete/404 never acknowledge."""
        path = f"/ingest/v2/streams/{batch['stream_id']}/batches/{batch['seq']}/receipt"
        reply = await self._request("GET", path, body=b"")
        return self.validate_ack(reply, batch)

    async def close(self) -> None:
        """Release the data client after in-flight tasks have been cancelled and settled."""
        error: Exception | None = None
        for attribute in ("_client", "_auxiliary_client"):
            client = getattr(self, attribute)
            if client is not None:
                try:
                    await client.aclose()
                except Exception as exc:
                    error = error or exc
                else:
                    setattr(self, attribute, None)
        if error is not None:
            raise error
