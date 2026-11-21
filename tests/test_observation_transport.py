"""补充观测独立HTTP配额、能力协商与共享暂停回归。"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx
import pytest

from telemetry_exporter.v2_codec import PROTOCOL, aggregate_records, canonical_bytes, sha256_bytes
from telemetry_exporter.v2_transport import DeliveryError, V2Transport


def envelope() -> dict:
    """传输测试只提供已由观测codec验证的封装。"""
    observation = {"observation_id": "11111111-1111-4111-8111-111111111111",
                   "kind": "llm_before", "observed_at_ms": 1000, "data": {}}
    return {"protocol": PROTOCOL, "observation": observation,
            "payload_sha256": sha256_bytes(canonical_bytes(observation))}


async def test_observation_receipt_is_exact_and_capability_is_required() -> None:
    """不支持的接收端仅保留本地，不盲发新端点。"""
    calls: list[str] = []
    supported = False
    item = envelope()

    async def handler(request: httpx.Request) -> httpx.Response:
        """模拟能力和非计费持久回执，不模拟正式facts。"""
        calls.append(request.url.path)
        if request.url.path.endswith("capabilities"):
            return httpx.Response(200, json={"protocol": PROTOCOL, "observations": {
                "enabled": supported, "max_request_bytes": 1048576, "billing": False,
                "kinds": ["llm_before", "llm_after", "llm_failed", "log_counts"],
            }})
        return httpx.Response(201, json={"protocol": PROTOCOL,
            "observation_id": item["observation"]["observation_id"],
            "payload_sha256": item["payload_sha256"], "status": "stored", "billing": False})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        transport = V2Transport("http://127.0.0.1", auth_token="test", auxiliary_client=client)
        with pytest.raises(DeliveryError, match="observations_unsupported"):
            await transport.send_observation(item)
        assert calls == ["/ingest/v2/capabilities"]
        supported = True
        await transport.capabilities(refresh=True)
        receipt = await transport.send_observation(item)
        assert receipt["billing"] is False and receipt["status"] == "stored"
        assert calls[-1] == "/ingest/v2/observations"


@pytest.mark.parametrize("change", [{"billing": True}, {"status": "processing"},
    {"payload_sha256": "0" * 64}, {"observation_id": "22222222-2222-4222-8222-222222222222"},
    {"extra": "forbidden"}])
async def test_observation_wrong_receipt_never_acknowledges(change: dict) -> None:
    """错误身份、计费标记和不完整接管回执不能回收本地责任。"""
    item = envelope()

    async def handler(request: httpx.Request) -> httpx.Response:
        """仅改变回执字段，以检验严格合同。"""
        if request.url.path.endswith("capabilities"):
            return httpx.Response(200, json={"protocol": PROTOCOL, "observations": {
                "enabled": True, "max_request_bytes": 1048576, "billing": False,
                "kinds": ["llm_before", "llm_after", "llm_failed", "log_counts"],
            }})
        return httpx.Response(200, json={"protocol": PROTOCOL,
            "observation_id": item["observation"]["observation_id"],
            "payload_sha256": item["payload_sha256"], "status": "already_stored",
            "billing": False, **change})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        transport = V2Transport("http://127.0.0.1", auth_token="test", auxiliary_client=client)
        with pytest.raises(DeliveryError, match="observation_receipt_invalid"):
            await transport.send_observation(item)


async def test_auxiliary_auth_failure_pauses_the_shared_control_plane() -> None:
    """独立连接池不能绕过共享凭据暂停和围栏。"""
    async def handler(request: httpx.Request) -> httpx.Response:
        """模拟认证拒绝，不含真实秘密。"""
        return httpx.Response(401, json={"error": "unauthorized"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        transport = V2Transport("http://127.0.0.1", auth_token="test", auxiliary_client=client)
        with pytest.raises(DeliveryError):
            await transport.capabilities()
        assert transport.pause_reason == "credentials_rejected"
        with pytest.raises(DeliveryError, match="credentials_rejected"):
            transport.writer_headers()


async def test_observations_do_not_wait_for_both_fact_upload_quotas() -> None:
    """占满真实事实semaphore后，辅助能力与发送仍可完成。"""
    item = envelope()

    async def handler(request: httpx.Request) -> httpx.Response:
        """返回固定白名单能力与回执。"""
        if request.url.path.endswith("capabilities"):
            return httpx.Response(200, json={"protocol": PROTOCOL, "observations": {
                "enabled": True, "max_request_bytes": 1048576, "billing": False,
                "kinds": ["llm_before"],
            }})
        return httpx.Response(201, json={"protocol": PROTOCOL,
            "observation_id": item["observation"]["observation_id"],
            "payload_sha256": item["payload_sha256"], "status": "stored", "billing": False})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        transport = V2Transport("http://127.0.0.1", auth_token="test", auxiliary_client=client)
        await transport._semaphore.acquire()
        await transport._semaphore.acquire()
        try:
            receipt = await asyncio.wait_for(transport.send_observation(item), timeout=1)
            assert receipt["status"] == "stored"
        finally:
            transport._semaphore.release()
            transport._semaphore.release()


@pytest.mark.parametrize("supported", [False, True])
async def test_long_identity_waits_for_explicit_receiver_capability(supported: bool) -> None:
    """长身份不能盲发给旧端；能力足够时不改变冻结bytes。"""
    root = next(parent for parent in Path(__file__).resolve().parents if (parent / "pyproject.toml").is_file())
    content = json.loads((root / "test/plugins/telemetry_exporter/fixtures/v2_golden.json").read_text(encoding="utf-8"))["content"]
    content["payload"]["request_records"][0]["model_name"] = "x" * 257
    content["payload"]["aggregate_rows"] = aggregate_records(content["payload"]["request_records"])
    raw = canonical_bytes(content)
    batch = {**{key: content[key] for key in ("stream_id", "seq", "batch_id")},
             "content_bytes": raw, "payload_sha256": sha256_bytes(raw)}
    sends: list[bytes] = []

    async def capability(request: httpx.Request) -> httpx.Response:
        """模拟旧接收端或支持长身份的接收端。"""
        return httpx.Response(200, json={"protocol": PROTOCOL,
            **({"model_identity_max_chars": 65536, "batch_features": ["model_identity_extended"]} if supported else {})})

    async def data(request: httpx.Request) -> httpx.Response:
        """记录线上冻结封装，回传完整事实回执。"""
        sends.append(request.content)
        return httpx.Response(201, json={"protocol": PROTOCOL, **{key: batch[key]
            for key in ("stream_id", "seq", "batch_id", "payload_sha256")},
            "status": "stored", "ordering_state": "pending_apply",
            "applied_through_seq": -1, "missing_expected_seq": None})

    async with httpx.AsyncClient(transport=httpx.MockTransport(capability)) as aux:
        async with httpx.AsyncClient(transport=httpx.MockTransport(data)) as client:
            transport = V2Transport("http://127.0.0.1", auth_token="test", client=client, auxiliary_client=aux)
            transport._identity = {"stream_id": content["stream_id"], "owner_token": "test-owner"}
            transport._term = 1
            if supported:
                assert (await transport.upload(batch))["status"] == "stored"
                assert len(sends) == 1 and raw in sends[0]
            else:
                with pytest.raises(DeliveryError, match="receiver_identity_capability_required"):
                    await transport.upload(batch)
                assert sends == []
