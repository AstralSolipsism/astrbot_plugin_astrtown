from __future__ import annotations

from typing import Any

from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.star import Context, Star
from astrbot.core.config.default import CONFIG_METADATA_2

from astrbot.api import logger


class AstrTownPlugin(Star):
    _registered: bool = False

    _astrtown_items = {
        "astrtown_gateway_url": {
            "description": "Gateway URL",
            "type": "string",
            "hint": "Gateway 服务地址（HTTP），WebSocket 连接将自动推导",
            "default": "http://localhost:40010",
        },
        "astrtown_token": {
            "description": "NPC secret token",
            "type": "string",
            "hint": "AstrTown NPC 绑定的 secretToken",
        },
        "astrtown_ws_reconnect_min_delay": {
            "description": "ws reconnect min delay (s)",
            "type": "int",
            "hint": "WS 断线最小重连延迟秒数",
        },
        "astrtown_ws_reconnect_max_delay": {
            "description": "ws reconnect max delay (s)",
            "type": "int",
            "hint": "WS 断线最大重连延迟秒数",
        },
    }

    def __init__(self, context: Context, config: dict):
        super().__init__(context, config)
        self._injected_config_keys: set[str] = set()
        # Import adapter to register via decorator
        from .adapter.astrtown_adapter import AstrTownAdapter  # noqa: F401

    def _register_config(self):
        if self._registered:
            return False

        platform_group = CONFIG_METADATA_2.get("platform_group")
        metadata = platform_group.get("metadata") if isinstance(platform_group, dict) else None
        platform = metadata.get("platform") if isinstance(metadata, dict) else None
        items = platform.get("items") if isinstance(platform, dict) else None
        if not isinstance(items, dict):
            logger.warning(
                "[astrtown] CONFIG_METADATA_2 structure changed; skip metadata injection: platform_group.metadata.platform.items"
            )
            return False

        try:
            for name in list(self._astrtown_items):
                if name not in items:
                    items[name] = self._astrtown_items[name]
                    self._injected_config_keys.add(name)
        except Exception as e:
            logger.error(f"[astrtown] 注册平台元数据失败: {e}", exc_info=True)
            return False

        self._registered = True
        return True

    def _unregister_config(self):
        if not self._registered:
            return False

        platform_group = CONFIG_METADATA_2.get("platform_group")
        metadata = platform_group.get("metadata") if isinstance(platform_group, dict) else None
        platform = metadata.get("platform") if isinstance(metadata, dict) else None
        items = platform.get("items") if isinstance(platform, dict) else None
        if not isinstance(items, dict):
            logger.warning(
                "[astrtown] CONFIG_METADATA_2 structure changed; skip metadata cleanup: platform_group.metadata.platform.items"
            )
            return False

        try:
            for name in list(self._injected_config_keys):
                items.pop(name, None)
        except Exception as e:
            logger.error(f"[astrtown] 清理平台元数据失败: {e}", exc_info=True)
            return False

        self._injected_config_keys.clear()
        self._registered = False
        return True

    async def initialize(self):
        self._register_config()

        # Extract default persona system prompt and make it available to adapter.
        try:
            persona_mgr = getattr(self.context, "persona_manager", None)
            if persona_mgr is None:
                logger.warning(
                    "[astrtown] persona_manager not found on context; skip persona extraction"
                )
                return

            default_persona = await persona_mgr.get_default_persona_v3()
            prompt = None
            try:
                prompt = default_persona.get("prompt") if isinstance(default_persona, dict) else None
            except Exception:
                prompt = None

            description = str(prompt or "").strip()
            if not description:
                logger.info("[astrtown] default persona prompt empty; skip adapter injection")
                return

            from .adapter.astrtown_adapter import set_persona_data

            set_persona_data(description)
            logger.info("[astrtown] persona description injected into adapter")
        except Exception as e:
            logger.warning(f"[astrtown] extract/inject persona failed: {e}")

    async def terminate(self):
        self._unregister_config()

    # ==================== LLM Tools ====================

    @filter.llm_tool(name="move_to")
    async def move_to(self, event: AstrMessageEvent, target_player_id: str):
        """Move to a target player.

        Args:
            target_player_id(string): Target playerId to move toward
        """
        adapter = getattr(event, "adapter", None)
        if adapter is None or not hasattr(adapter, "send_command"):
            return "AstrTown adapter not available on this event"

        return await adapter.send_command(
            "command.move_to",
            {"targetPlayerId": target_player_id},
        )

    @filter.llm_tool(name="say")
    async def say(
        self,
        event: AstrMessageEvent,
        conversation_id: str,
        text: str,
        leave_after: bool = False,
    ):
        """Send a message in a conversation.

        Args:
            conversation_id(string): Target conversationId
            text(string): Message text
            leave_after(boolean): Leave the conversation after sending, default false
        """
        adapter = getattr(event, "adapter", None)
        if adapter is None or not hasattr(adapter, "send_command"):
            return "AstrTown adapter not available on this event"

        return await adapter.send_command(
            "command.say",
            {"conversationId": conversation_id, "text": text, "leaveAfter": bool(leave_after)},
        )

    @filter.llm_tool(name="set_activity")
    async def set_activity(self, event: AstrMessageEvent, description: str, emoji: str = "", duration: int = 30000):
        """Set current activity status.

        Args:
            description(string): Activity description
            emoji(string): Activity emoji (can be empty)
            duration(number): Duration in milliseconds
        """
        adapter = getattr(event, "adapter", None)
        if adapter is None or not hasattr(adapter, "send_command"):
            return "AstrTown adapter not available on this event"

        duration_ms = 30000
        try:
            duration_ms = int(duration)
        except (TypeError, ValueError):
            logger.warning(f"[astrtown] set_activity invalid duration: {duration!r}, using {duration_ms}")

        return await adapter.send_command(
            "command.set_activity",
            {"description": description, "emoji": emoji, "duration": duration_ms},
        )

    @filter.llm_tool(name="accept_invite")
    async def accept_invite(self, event: AstrMessageEvent, conversation_id: str, inviter_player_id: str):
        """Accept a conversation invite.

        Args:
            conversation_id(string): conversationId to join
            inviter_player_id(string): inviterPlayerId from conversation.invited payload
        """
        adapter = getattr(event, "adapter", None)
        if adapter is None or not hasattr(adapter, "send_command"):
            return "AstrTown adapter not available on this event"

        return await adapter.send_command(
            "command.accept_invite",
            {"conversationId": conversation_id, "inviterPlayerId": inviter_player_id},
        )

    @filter.llm_tool(name="invite")
    async def invite(self, event: AstrMessageEvent, target_player_id: str):
        """Invite a player to start a conversation.

        Args:
            target_player_id(string): Target playerId to invite
        """
        adapter = getattr(event, "adapter", None)
        if adapter is None or not hasattr(adapter, "send_command"):
            return "AstrTown adapter not available on this event"

        return await adapter.send_command(
            "command.invite",
            {"targetPlayerId": target_player_id},
        )

    @filter.llm_tool(name="leave_conversation")
    async def leave_conversation(self, event: AstrMessageEvent, conversation_id: str):
        """Leave an active conversation.

        Args:
            conversation_id(string): conversationId to leave
        """
        adapter = getattr(event, "adapter", None)
        if adapter is None or not hasattr(adapter, "send_command"):
            return "AstrTown adapter not available on this event"

        return await adapter.send_command(
            "command.leave_conversation",
            {"conversationId": conversation_id},
        )

    @filter.llm_tool(name="do_something")
    async def do_something(self, event: AstrMessageEvent, action_type: str, args: dict[str, Any] | None = None):
        """Send a raw 'do_something' command to AstrTown via Gateway.

        Use this when you need an action not covered by high-level tools.

        Args:
            action_type(string): Action type name (AstrTown-side)
            args(object): Action arguments object
        """
        adapter = getattr(event, "adapter", None)
        if adapter is None or not hasattr(adapter, "send_command"):
            return "AstrTown adapter not available on this event"

        payload = {"actionType": action_type, "args": args or {}}
        return await adapter.send_command("command.do_something", payload)
