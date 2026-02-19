from __future__ import annotations

import asyncio
import json
import random
import time
from collections.abc import Coroutine
from typing import Any

from .protocol import (
    AuthErrorMessage,
    AuthErrorPayload,
    CommandAck,
    CommandAckPayload,
    ConnectedMessage,
    ConnectedPayload,
    WorldEvent,
)
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from astrbot import logger
from astrbot.api.message_components import Plain
from astrbot.api.platform import (
    AstrBotMessage,
    MessageMember,
    MessageType,
    Platform,
    PlatformMetadata,
    register_platform_adapter,
)

try:
    import aiohttp
except Exception:  # pragma: no cover
    aiohttp = None

_PERSONA_DESCRIPTION: str | None = None


def set_persona_data(description: str) -> None:
    global _PERSONA_DESCRIPTION
    desc = (description or "").strip()
    _PERSONA_DESCRIPTION = desc or None


def get_persona_data() -> str | None:
    return _PERSONA_DESCRIPTION

try:
    from websockets.asyncio.client import connect
    from websockets.exceptions import ConnectionClosed
except Exception as e:  # pragma: no cover
    raise RuntimeError(
        "astrbot_plugin_astrtown requires 'websockets' dependency available in AstrBot runtime"
    ) from e

from .astrtown_event import AstrTownMessageEvent
from .id_util import new_id


@register_platform_adapter(
    "astrtown",
    "AstrTown 适配器 - 通过 Gateway 将游戏世界抽象为消息平台",
    default_config_tmpl={
        "astrtown_gateway_url": "http://localhost:40010",
        "astrtown_token": "",
        "astrtown_ws_reconnect_min_delay": 1,
        "astrtown_ws_reconnect_max_delay": 30,
    },
)
class AstrTownAdapter(Platform):
    def __init__(
        self,
        platform_config: dict,
        platform_settings: dict,
        event_queue: asyncio.Queue,
    ) -> None:
        super().__init__(platform_config, event_queue)

        self.settings = platform_settings
        self.gateway_url = str(
            platform_config.get("astrtown_gateway_url", "http://localhost:40010")
        ).rstrip("/")
        self.token = str(platform_config.get("astrtown_token", ""))

        # Internal hard-coded protocol details: do not expose as user config.
        self.subscribe = "*"
        self.protocol_version_range = "1-1"

        self.reconnect_min_delay = self._safe_int(
            platform_config.get("astrtown_ws_reconnect_min_delay", 1),
            1,
            "astrtown_ws_reconnect_min_delay",
            "platform_config",
        )
        self.reconnect_max_delay = self._safe_int(
            platform_config.get("astrtown_ws_reconnect_max_delay", 30),
            30,
            "astrtown_ws_reconnect_max_delay",
            "platform_config",
        )

        platform_id = platform_config.get("id", "astrtown_default")
        self._metadata = PlatformMetadata(
            name="astrtown",
            description="AstrTown 平台适配器",
            id=platform_id,
        )

        self._tasks: list[asyncio.Task] = []
        self._stop_event = asyncio.Event()
        self._ws = None

        self._pending_commands: dict[str, asyncio.Future[CommandAckPayload]] = {}

        self._agent_id: str | None = None
        self._player_id: str | None = None
        self._world_id: str | None = None
        self._player_name: str | None = None
        self._negotiated_version: int | None = None

    def meta(self) -> PlatformMetadata:
        return self._metadata

    def run(self) -> Coroutine[Any, Any, None]:
        return self._run()

    async def _run(self) -> None:
        if not self.token:
            logger.error("[AstrTown] token 未配置，适配器不启动")
            return

        logger.info("[AstrTown] 启动 AstrTown 平台适配器")
        self._stop_event.clear()

        ws_task = asyncio.create_task(self._ws_loop(), name="astrtown_ws_loop")
        self._tasks = [ws_task]

        try:
            await asyncio.gather(*self._tasks)
        except asyncio.CancelledError:
            logger.info("[AstrTown] adapter cancelled")

    async def terminate(self):
        logger.info("[AstrTown] terminate")
        self._stop_event.set()

        for fut in list(self._pending_commands.values()):
            if not fut.done():
                fut.cancel()
        self._pending_commands.clear()

        for t in self._tasks:
            if not t.done():
                t.cancel()

        ws = self._ws
        if ws is not None:
            try:
                await ws.close()
            except Exception:
                pass

    def get_binding(self) -> dict[str, str | int | None]:
        return {
            "agentId": self._agent_id,
            "playerId": self._player_id,
            "worldId": self._world_id,
            "playerName": self._player_name,
            "protocolVersion": self._negotiated_version,
        }

    async def send_command(self, msg_type: str, payload: dict[str, Any]) -> dict[str, Any]:
        ws = self._ws
        if ws is None:
            return {"ok": False, "error": "WebSocket not connected"}

        command_id = new_id("cmd")
        now_ms = int(time.time() * 1000)
        version = int(self._negotiated_version or 1)
        msg = {
            "type": msg_type,
            "id": command_id,
            "version": version,
            "timestamp": now_ms,
            "payload": payload,
        }

        loop = asyncio.get_running_loop()
        fut: asyncio.Future[CommandAckPayload] = loop.create_future()
        self._pending_commands[command_id] = fut

        try:
            await ws.send(json.dumps(msg, ensure_ascii=False))
        except Exception as e:
            self._pending_commands.pop(command_id, None)
            return {"ok": False, "error": f"send failed: {e}"}

        try:
            ack_payload = await asyncio.wait_for(fut, timeout=3.0)
        except asyncio.TimeoutError:
            self._pending_commands.pop(command_id, None)
            return {
                "ok": False,
                "status": "timeout",
                "commandId": command_id,
                "note": "command sent, ack timeout",
            }
        except Exception as e:
            self._pending_commands.pop(command_id, None)
            return {"ok": False, "commandId": command_id, "error": f"ack wait failed: {e}"}

        if ack_payload.status == "rejected":
            logger.warning(f"[AstrTown] 命令被拒绝: commandType={msg_type}, agentId={self._agent_id}, reason={ack_payload.reason}")
            return {"ok": False, "commandId": command_id, "reason": ack_payload.reason}

        if ack_payload.status == "accepted":
            logger.info(f"[AstrTown] 命令发送成功: commandType={msg_type}, agentId={self._agent_id}, status={ack_payload.status}")
            return {"ok": True, "commandId": command_id}

        return {
            "ok": False,
            "commandId": command_id,
            "status": "invalid_ack_status",
            "ackStatus": ack_payload.status,
        }

    def _build_ws_connect_url(self) -> str:
        ws_base = self.gateway_url
        if ws_base.startswith("https://"):
            ws_base = "wss://" + ws_base[len("https://") :]
        elif ws_base.startswith("http://"):
            ws_base = "ws://" + ws_base[len("http://") :]

        ws_url = ws_base.rstrip("/") + "/ws/bot"
        query = urlencode(
            {
                "token": self.token,
                "v": self.protocol_version_range,
                "subscribe": self.subscribe,
            }
        )
        return f"{ws_url}?{query}"

    def _mask_ws_url_for_log(self, url: str) -> str:
        """Mask sensitive query params (token) in ws url for logging."""
        try:
            p = urlparse(url)
            q = parse_qsl(p.query, keep_blank_values=True)
            masked = []
            for k, v in q:
                if k.lower() == "token" and v:
                    masked.append((k, "***"))
                else:
                    masked.append((k, v))
            new_query = urlencode(masked)
            return urlunparse((p.scheme, p.netloc, p.path, p.params, new_query, p.fragment))
        except Exception:
            # Best-effort fallback: avoid leaking token even if url parsing fails.
            return url.split("?")[0] + "?token=***" if "?" in url else url

    @staticmethod
    def _safe_int(value: Any, default: int, field: str, msg_type: str) -> int:
        try:
            return int(value)
        except (TypeError, ValueError):
            logger.warning(f"[AstrTown] invalid {field} for {msg_type}: {value!r}, using {default}")
            return default

    async def _ws_loop(self) -> None:
        delay = float(self.reconnect_min_delay)
        while not self._stop_event.is_set():
            try:
                await self._ws_connect_once()
                delay = float(self.reconnect_min_delay)
            except asyncio.CancelledError:
                return
            except Exception as e:
                logger.error(f"[AstrTown] ws loop error: {e}", exc_info=True)

            if self._stop_event.is_set():
                return

            jitter = random.random() * 0.3 + 0.85
            sleep_s = min(delay * jitter, float(self.reconnect_max_delay))
            logger.warn(f"[AstrTown] reconnect in {sleep_s:.1f}s")
            await asyncio.sleep(sleep_s)
            delay = min(delay * 2.0, float(self.reconnect_max_delay))

    async def _ws_connect_once(self) -> None:
        url = self._build_ws_connect_url()
        logger.info(f"[AstrTown] connecting ws: {self._mask_ws_url_for_log(url)}")

        try:
            async with connect(
                url,
                ping_interval=30,
                ping_timeout=10,
                close_timeout=5,
                max_queue=256,
            ) as websocket:
                self._ws = websocket
                logger.info("[AstrTown] ws connected")

                async for raw in websocket:
                    if self._stop_event.is_set():
                        break

                    if not isinstance(raw, str):
                        if isinstance(raw, (bytes, bytearray, memoryview)):
                            try:
                                raw = bytes(raw).decode("utf-8")
                            except Exception as e:
                                logger.debug(f"[AstrTown] ws recv non-utf8 binary frame ignored: {e}")
                                continue
                        else:
                            logger.debug(f"[AstrTown] ws recv unknown frame type ignored: {type(raw)!r}")
                            continue

                    try:
                        data = json.loads(raw)
                    except Exception as e:
                        logger.debug(f"[AstrTown] ws recv invalid json ignored: {e}")
                        continue

                    if not isinstance(data, dict):
                        logger.debug(f"[AstrTown] ws recv non-object json ignored: {type(data)!r}")
                        continue

                    await self._handle_ws_message(data)
        finally:
            # Ensure we don't keep stale ws reference/binding across reconnects.
            self._ws = None
            self._negotiated_version = None
            self._agent_id = None
            self._player_id = None
            self._world_id = None
            self._player_name = None

            if self._pending_commands:
                err = ConnectionError("WebSocket disconnected")
                for command_id, fut in list(self._pending_commands.items()):
                    if fut.done():
                        continue
                    try:
                        fut.set_exception(err)
                    except Exception:
                        try:
                            fut.cancel()
                        except Exception:
                            pass
                self._pending_commands.clear()

    async def _handle_ws_message(self, data: dict[str, Any]) -> None:
        msg_type = str(data.get("type") or "")

        if msg_type == "ping":
            await self._handle_ping(data)
            return

        if msg_type == "connected":
            payload_raw = data.get("payload")
            if not isinstance(payload_raw, dict):
                logger.debug(f"[AstrTown] connected payload invalid: {type(payload_raw)!r}")
                return
            try:
                payload = ConnectedPayload(**payload_raw)
            except (TypeError, ValueError, KeyError) as e:
                logger.warn(f"[AstrTown] connected payload parse failed, ignored: {e}")
                return
            _msg = ConnectedMessage(
                type="connected",
                id=str(data.get("id") or ""),
                version=self._safe_int(data.get("version", 1), 1, "version", "connected"),
                timestamp=self._safe_int(data.get("timestamp", 0), 0, "timestamp", "connected"),
                payload=payload,
            )
            self._agent_id = _msg.payload.agentId
            self._player_id = _msg.payload.playerId
            self._world_id = _msg.payload.worldId
            self._player_name = _msg.payload.playerName
            self._negotiated_version = self._safe_int(
                _msg.payload.negotiatedVersion,
                self._safe_int(_msg.version, 1, "version", "connected"),
                "negotiatedVersion",
                "connected",
            )
            logger.info(
                f"[AstrTown] authenticated agentId={self._agent_id} playerId={self._player_id} worldId={self._world_id} v={self._negotiated_version}"
            )

            try:
                await self._sync_persona_to_gateway(player_id=self._player_id)
            except Exception as e:
                logger.warning(f"[AstrTown] sync persona failed: {e}")

            return

        if msg_type == "auth_error":
            payload_raw = data.get("payload")
            if not isinstance(payload_raw, dict):
                logger.debug(f"[AstrTown] auth_error payload invalid: {type(payload_raw)!r}")
                return
            try:
                payload = AuthErrorPayload(**payload_raw)
            except (TypeError, ValueError, KeyError) as e:
                logger.warn(f"[AstrTown] auth_error payload parse failed, ignored: {e}")
                return
            _msg = AuthErrorMessage(
                type="auth_error",
                id=str(data.get("id") or ""),
                version=self._safe_int(data.get("version", 1), 1, "version", "auth_error"),
                timestamp=self._safe_int(data.get("timestamp", 0), 0, "timestamp", "auth_error"),
                payload=payload,
            )
            logger.error(f"[AstrTown] auth_error code={_msg.payload.code} message={_msg.payload.message}")
            try:
                await self._ws.close()
            except Exception:
                pass
            return

        if msg_type == "command.ack":
            payload_raw = data.get("payload")
            if not isinstance(payload_raw, dict):
                logger.debug(f"[AstrTown] command.ack payload invalid: {type(payload_raw)!r}")
                return
            try:
                payload = CommandAckPayload(**payload_raw)
            except TypeError as e:
                logger.debug(f"[AstrTown] command.ack payload parse failed: {e}")
                return
            ack = CommandAck(
                type="command.ack",
                id=str(data.get("id") or ""),
                timestamp=self._safe_int(data.get("timestamp", 0), 0, "timestamp", "command.ack"),
                payload=payload,
            )
            command_id = ack.payload.commandId
            if not isinstance(command_id, str):
                logger.debug(f"[AstrTown] command.ack commandId invalid type: {type(command_id)!r}")
                return
            if not command_id:
                logger.debug("[AstrTown] command.ack commandId empty")
                return

            fut = self._pending_commands.pop(command_id, None)
            if fut is None:
                logger.debug(f"[AstrTown] command.ack for unknown commandId={command_id}")
                return
            if not fut.done():
                fut.set_result(ack.payload)
            return

        if msg_type.startswith("agent.") or msg_type.startswith("conversation.") or msg_type.startswith("action."):
            await self._handle_world_event(data)
            return

        logger.debug(f"[AstrTown] ws recv unknown message type ignored: {msg_type!r}")

    async def _handle_ping(self, data: dict[str, Any]) -> None:
        ws = self._ws
        if ws is None:
            return
        pong = {
            "type": "pong",
            "id": str(data.get("id") or new_id("pong")),
            "timestamp": int(time.time() * 1000),
            "payload": {},
        }
        try:
            await ws.send(json.dumps(pong, ensure_ascii=False))
        except ConnectionClosed:
            return
        except Exception:
            return

    async def _handle_world_event(self, data: dict[str, Any]) -> None:
        payload_raw = data.get("payload")
        metadata_raw = data.get("metadata")
        if payload_raw is None:
            payload_raw = {}
        if not isinstance(payload_raw, dict):
            logger.debug(f"[AstrTown] world event payload invalid: {type(payload_raw)!r}")
            return
        if metadata_raw is not None and not isinstance(metadata_raw, dict):
            logger.debug(f"[AstrTown] world event metadata invalid: {type(metadata_raw)!r}")
            metadata_raw = None

        evt = WorldEvent(
            type=str(data.get("type") or ""),
            id=str(data.get("id") or ""),
            version=self._safe_int(data.get("version", 1), 1, "version", "world_event"),
            timestamp=self._safe_int(data.get("timestamp", 0), 0, "timestamp", "world_event"),
            expiresAt=self._safe_int(data.get("expiresAt", 0), 0, "expiresAt", "world_event"),
            payload=payload_raw,
            metadata=metadata_raw,
        )

        event_id = evt.id
        event_type = evt.type
        payload = evt.payload

        text = self._format_event_to_text(event_type, payload)
        session_id = self._build_session_id(event_type, payload)

        abm = AstrBotMessage()
        abm.self_id = str(self._player_id or self.client_self_id)
        msg_payload_raw = payload.get("message")
        msg_payload = msg_payload_raw if isinstance(msg_payload_raw, dict) else {}
        if event_type == "conversation.message":
            speaker_id = msg_payload.get("speakerId")
            speaker_name = speaker_id
        elif event_type == "conversation.invited":
            speaker_id = payload.get("inviterId")
            speaker_name = payload.get("inviterName") or speaker_id
        else:
            speaker_id = None
            speaker_name = None
        abm.sender = MessageMember(
            user_id=str(speaker_id or "system"),
            nickname=str(speaker_name or "AstrTown"),
        )
        abm.type = MessageType.GROUP_MESSAGE
        abm.session_id = session_id
        abm.message_id = event_id or new_id("evt")
        abm.message = [Plain(text=text)]
        abm.message_str = text
        abm.raw_message = data
        abm.timestamp = int(time.time())

        event = AstrTownMessageEvent(
            message_str=text,
            message_obj=abm,
            platform_meta=self._metadata,
            session_id=session_id,
            adapter=self,
            world_event=data,
        )

        event.set_extra("event_type", event_type)
        event.set_extra("event_id", event_id)
        conversation_id = str(payload.get("conversationId") or "")
        if conversation_id:
            event.set_extra("conversation_id", conversation_id)

        # 这些事件本质是“外部世界推送”，应当触发 LLM。
        event.is_wake = True
        event.is_at_or_wake_command = True

        try:
            self.commit_event(event)
        except Exception as e:
            logger.error(f"[AstrTown] commit_event failed for eventId={event_id} type={event_type}: {e}", exc_info=True)
            return

        logger.info(f"[AstrTown] 已接收世界事件: eventId={event_id}, eventType={event_type}, agentId={self._agent_id}")

        # Ack only after event is successfully committed.
        try:
            await self._send_event_ack(event_id)
        except Exception as e:
            logger.warning(f"[AstrTown] send event ack failed for eventId={event_id}: {e}")

    async def _send_event_ack(self, event_id: str) -> None:
        if not event_id:
            return
        ws = self._ws
        if ws is None:
            return
        ack = {
            "type": "event.ack",
            "id": new_id("ack"),
            "timestamp": int(time.time() * 1000),
            "payload": {"eventId": event_id},
        }
        try:
            await ws.send(json.dumps(ack, ensure_ascii=False))
        except ConnectionClosed:
            return
        except Exception:
            return
        logger.info(f"[AstrTown] 事件ACK已发送: eventId={event_id}")

    def _build_session_id(self, _event_type: str, payload: dict[str, Any]) -> str:
        # Keep a stable session identity so AstrBot can consistently route to
        # the same UMO/persona configuration for this NPC.
        player_id = str(self._player_id or payload.get("playerId") or "").strip()
        world_id = str(self._world_id or payload.get("worldId") or "").strip()

        if player_id and world_id:
            return f"astrtown:player:{player_id}:world:{world_id}"
        if player_id:
            return f"astrtown:player:{player_id}"
        if world_id:
            return f"astrtown:world:{world_id}"
        return "astrtown:world:default"

    async def _sync_persona_to_gateway(self, player_id: str | None) -> None:
        """Best-effort sync persona description to Gateway -> Convex.

        Never logs token / request body.
        """
        if aiohttp is None:
            logger.warning("[AstrTown] aiohttp not available; skip persona sync")
            return

        pid = (player_id or "").strip()
        if not pid:
            logger.debug("[AstrTown] skip persona sync: playerId empty")
            return

        description = get_persona_data()
        if not description:
            logger.info("[AstrTown] persona description empty; skip sync")
            return

        url = self.gateway_url.rstrip("/") + "/api/bot/description/update"
        headers = {"Authorization": f"Bearer {self.token}"}
        body = {"playerId": pid, "description": description}

        try:
            timeout = aiohttp.ClientTimeout(total=10)
            async with aiohttp.ClientSession(timeout=timeout) as session:
                async with session.post(url, json=body, headers=headers) as resp:
                    if resp.status < 200 or resp.status >= 300:
                        text = ""
                        try:
                            text = await resp.text()
                        except Exception:
                            text = ""
                        logger.warning(
                            f"[AstrTown] persona sync http {resp.status} for playerId={pid}: {text[:200]}"
                        )
                        return
        except Exception as e:
            logger.warning(f"[AstrTown] persona sync request failed for playerId={pid}: {e}")
            return

        logger.info(f"[AstrTown] persona synced for playerId={pid}")

    def _format_event_to_text(self, event_type: str, payload: dict[str, Any]) -> str:
        if event_type == "conversation.message":
            message_raw = payload.get("message")
            message = message_raw if isinstance(message_raw, dict) else {}
            speaker_id = message.get("speakerId")
            content = message.get("content")
            return (
                "[AstrTown] 你收到了对话消息\n"
                f"对话ID：{payload.get('conversationId')}\n"
                f"发言者ID：{speaker_id}\n"
                f"对方说：{content}"
            )

        if event_type == "conversation.started":
            return (
                "[AstrTown] 你开始了新的对话\n"
                f"对话ID：{payload.get('conversationId')}\n"
                f"参与者：{payload.get('otherParticipantIds')}"
            )

        if event_type == "conversation.invited":
            return (
                "[AstrTown] 你收到了对话邀请\n"
                f"对话ID：{payload.get('conversationId')}\n"
                f"邀请者ID：{payload.get('inviterId')}\n"
                f"邀请者昵称：{payload.get('inviterName')}\n"
                "你必须二选一立刻响应邀请：\n"
                "- 接受：调用工具 accept_invite(conversation_id, inviter_player_id)\n"
                "- 拒绝：调用工具 reject_invite(conversation_id)\n"
                "不要只输出文字，必须通过工具调用完成响应。"
            )

        if event_type == "agent.state_changed":
            pos = payload.get("position") or {}
            return (
                "[AstrTown] 你的状态发生变化\n"
                f"状态：{payload.get('state')}\n"
                f"位置：({pos.get('x')},{pos.get('y')})\n"
                f"是否在对话中：{payload.get('inConversation')}\n"
                f"当前活动：{payload.get('currentActivity')}"
            )

        if event_type == "action.finished":
            return (
                "[AstrTown] 你的动作已完成\n"
                f"动作类型：{payload.get('actionType')}\n"
                f"是否成功：{payload.get('success')}\n"
                f"动作结果：{payload.get('result')}"
            )

        # fallback: avoid injecting the full payload into context.
        payload_str = json.dumps(payload, ensure_ascii=False)
        if len(payload_str) > 500:
            payload_str = payload_str[:500] + "..."
        return f"[AstrTown] 收到事件 {event_type}：{payload_str}"
