# Licensed under the HealthPorta Non-Commercial License (see LICENSE).
"""SockJS and DDP websocket transport helpers for MyMedicalShopper discovery."""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any
from urllib.parse import urlsplit

import aiohttp

from process.discovery.compat import discovery_attr, discovery_override
from process.discovery.models import USER_AGENT, _utc_now
from process.ptg_parts.canonical import semantic_hash


def _mymedicalshopper_sockjs_ws_url(base_url: str) -> str:
    parsed = urlsplit(str(base_url or ""))
    scheme = "wss" if parsed.scheme == "https" else "ws"
    server_id = str(abs(hash((parsed.netloc, os.getpid()))) % 1000).zfill(3)
    try:
        task_id = id(asyncio.current_task())
    except RuntimeError:
        task_id = 0
    session_id = semantic_hash(
        {
            "url": base_url,
            "pid": os.getpid(),
            "task": task_id,
            "ts": discovery_override("_utc_now", _utc_now)().isoformat(),
        },
        domain="mms_sockjs",
    )[:8]
    return f"{scheme}://{parsed.netloc}/sockjs/{server_id}/{session_id}/websocket"


def _mymedicalshopper_sockjs_messages(frame: str) -> list[dict[str, Any]]:
    text = str(frame or "")
    if text in {"o", "h"}:
        return []
    if not text.startswith("a"):
        return []
    try:
        payload = json.loads(text[1:])
    except json.JSONDecodeError:
        return []
    if not isinstance(payload, list):
        return []
    messages: list[dict[str, Any]] = []
    for item in payload:
        try:
            message = json.loads(str(item))
        except json.JSONDecodeError:
            continue
        if isinstance(message, dict):
            messages.append(message)
    return messages


async def _mymedicalshopper_ddp_send(ws: aiohttp.ClientWebSocketResponse, payload: dict[str, Any]) -> None:
    encoded = json.dumps([json.dumps(payload, separators=(",", ":"))], separators=(",", ":"))
    await ws.send_str(encoded)


async def _mymedicalshopper_ddp_recv(
    ws: aiohttp.ClientWebSocketResponse,
    *,
    timeout_seconds: float,
    deadline: float | None = None,
    operation: str = "response",
    overall_deadline: bool = False,
) -> list[dict[str, Any]]:
    active_deadline = deadline
    if active_deadline is None and overall_deadline:
        active_deadline = asyncio.get_running_loop().time() + timeout_seconds
    while True:
        frame_timeout = timeout_seconds
        if active_deadline is not None:
            remaining = active_deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                raise TimeoutError(f"MyMedicalShopper DDP {operation} timed out after {timeout_seconds:g}s")
            frame_timeout = min(timeout_seconds, remaining)
        try:
            frame = await asyncio.wait_for(ws.receive(), timeout=frame_timeout)
        except TimeoutError as exc:
            raise TimeoutError(f"MyMedicalShopper DDP {operation} timed out after {timeout_seconds:g}s") from exc
        if frame.type == aiohttp.WSMsgType.TEXT:
            messages = _mymedicalshopper_sockjs_messages(str(frame.data))
            returned_messages: list[dict[str, Any]] = []
            for message in messages:
                if message.get("msg") != "ping":
                    returned_messages.append(message)
                    continue
                pong_message_by_field: dict[str, Any] = {"msg": "pong"}
                if message.get("id") is not None:
                    pong_message_by_field["id"] = message.get("id")
                await discovery_override("_mymedicalshopper_ddp_send", _mymedicalshopper_ddp_send)(
                    ws, pong_message_by_field
                )
            if returned_messages:
                return returned_messages
            continue
        if frame.type in {
            aiohttp.WSMsgType.CLOSE,
            aiohttp.WSMsgType.CLOSED,
            aiohttp.WSMsgType.CLOSING,
        }:
            raise ValueError("MyMedicalShopper DDP websocket closed before a response was received")
        if frame.type == aiohttp.WSMsgType.ERROR:
            raise ValueError(f"MyMedicalShopper DDP websocket error: {ws.exception()}")


async def _mymedicalshopper_ddp_connect(
    session: aiohttp.ClientSession,
    base_url: str,
    *,
    timeout_seconds: float,
) -> aiohttp.ClientWebSocketResponse:
    await discovery_attr("_assert_fetch_url_allowed")(base_url)
    parsed = urlsplit(str(base_url or ""))
    origin = f"{parsed.scheme}://{parsed.netloc}"
    ws_timeout_cls: Any = aiohttp.ClientWSTimeout
    ws_url = discovery_override("_mymedicalshopper_sockjs_ws_url", _mymedicalshopper_sockjs_ws_url)(base_url)
    ws = await session.ws_connect(
        ws_url,
        headers={"User-Agent": discovery_override("USER_AGENT", USER_AGENT), "Origin": origin},
        timeout=ws_timeout_cls(ws_close=timeout_seconds),
    )
    await asyncio.wait_for(ws.receive(), timeout=timeout_seconds)
    ddp_send = discovery_override("_mymedicalshopper_ddp_send", _mymedicalshopper_ddp_send)
    ddp_recv = discovery_override("_mymedicalshopper_ddp_recv", _mymedicalshopper_ddp_recv)
    await ddp_send(ws, {"msg": "connect", "version": "1", "support": ["1", "pre2", "pre1"]})
    while True:
        for message in await ddp_recv(ws, timeout_seconds=timeout_seconds):
            if message.get("msg") == "connected":
                return ws
            if message.get("msg") == "failed":
                raise ValueError(f"MyMedicalShopper DDP connection failed: {message}")


async def _mymedicalshopper_ddp_call(
    ws: aiohttp.ClientWebSocketResponse,
    *,
    method: str,
    params: list[Any],
    request_id: str,
    timeout_seconds: float,
) -> Any:
    ddp_send = discovery_override("_mymedicalshopper_ddp_send", _mymedicalshopper_ddp_send)
    ddp_recv = discovery_override("_mymedicalshopper_ddp_recv", _mymedicalshopper_ddp_recv)
    await ddp_send(ws, {"msg": "method", "id": request_id, "method": method, "params": params})
    use_deferred_deadline = ddp_recv is _mymedicalshopper_ddp_recv
    deadline: float | None = None if use_deferred_deadline else asyncio.get_running_loop().time() + timeout_seconds
    while True:
        receive_started = asyncio.get_running_loop().time()
        recv_kwargs: dict[str, Any] = {
            "timeout_seconds": timeout_seconds,
            "deadline": deadline,
            "operation": f"method {method}",
        }
        if use_deferred_deadline and deadline is None:
            recv_kwargs["overall_deadline"] = True
        messages = await ddp_recv(ws, **recv_kwargs)
        if deadline is None:
            deadline = receive_started + timeout_seconds
        for message in messages:
            if message.get("msg") != "result" or message.get("id") != request_id:
                continue
            if message.get("error"):
                raise ValueError(f"MyMedicalShopper DDP method {method} failed: {message['error']}")
            return message.get("result")


async def _mymedicalshopper_ddp_subscribe_collect(
    ws: aiohttp.ClientWebSocketResponse,
    *,
    name: str,
    params: list[Any],
    sub_id: str,
    timeout_seconds: float,
) -> list[dict[str, Any]]:
    ddp_send = discovery_override("_mymedicalshopper_ddp_send", _mymedicalshopper_ddp_send)
    ddp_recv = discovery_override("_mymedicalshopper_ddp_recv", _mymedicalshopper_ddp_recv)
    await ddp_send(ws, {"msg": "sub", "id": sub_id, "name": name, "params": params})
    collected_messages: list[dict[str, Any]] = []
    use_deferred_deadline = ddp_recv is _mymedicalshopper_ddp_recv
    deadline: float | None = None if use_deferred_deadline else asyncio.get_running_loop().time() + timeout_seconds
    while True:
        receive_started = asyncio.get_running_loop().time()
        recv_kwargs: dict[str, Any] = {
            "timeout_seconds": timeout_seconds,
            "deadline": deadline,
            "operation": f"subscription {name}",
        }
        if use_deferred_deadline and deadline is None:
            recv_kwargs["overall_deadline"] = True
        messages = await ddp_recv(ws, **recv_kwargs)
        if deadline is None:
            deadline = receive_started + timeout_seconds
        for message in messages:
            if message.get("msg") in {"added", "changed", "removed"}:
                collected_messages.append(message)
                continue
            if message.get("msg") == "ready" and sub_id in (message.get("subs") or []):
                return collected_messages
            if message.get("msg") == "nosub" and message.get("id") == sub_id:
                raise ValueError(f"MyMedicalShopper DDP subscription {name} failed: {message.get('error') or message}")
