# -*- coding: utf-8 -*-
"""WebSocket Channel."""
from __future__ import annotations

import logging
import json
import asyncio
from typing import Any, Dict, List, Optional, Union

from fastapi import APIRouter, WebSocket, WebSocketDisconnect, Request

from ..base import (
    BaseChannel,
    ContentType,
    OutgoingContentPart,
    ProcessHandler,
    OnReplySent,
    TextContent,
)
from ....config.config import BaseChannelConfig

logger = logging.getLogger(__name__)

# Global state to keep track of active websockets by session_id
_active_websockets: Dict[str, WebSocket] = {}

class WebSocketChannelConfig(BaseChannelConfig):
    pass

class WebSocketChannel(BaseChannel):
    """WebSocket Channel: communicates with clients via WebSocket."""

    channel = "websocket"

    def __init__(
        self,
        process: ProcessHandler,
        enabled: bool = True,
        bot_prefix: str = "",
        on_reply_sent: OnReplySent = None,
        show_tool_details: bool = True,
        filter_tool_messages: bool = False,
        filter_thinking: bool = False,
    ):
        super().__init__(
            process,
            on_reply_sent=on_reply_sent,
            show_tool_details=show_tool_details,
            filter_tool_messages=filter_tool_messages,
            filter_thinking=filter_thinking,
        )
        self.enabled = enabled
        self.bot_prefix = bot_prefix

    @classmethod
    def from_env(
        cls,
        process: ProcessHandler,
        on_reply_sent: OnReplySent = None,
    ) -> "WebSocketChannel":
        return cls(
            process=process,
            enabled=True,
            on_reply_sent=on_reply_sent,
        )

    @classmethod
    def from_config(
        cls,
        process: ProcessHandler,
        config: Any,
        on_reply_sent: OnReplySent = None,
        show_tool_details: bool = True,
        filter_tool_messages: bool = False,
        filter_thinking: bool = False,
        **kwargs
    ) -> "WebSocketChannel":
        enabled = getattr(config, "enabled", True)
        bot_prefix = getattr(config, "bot_prefix", "")
        return cls(
            process=process,
            enabled=enabled,
            bot_prefix=bot_prefix,
            on_reply_sent=on_reply_sent,
            show_tool_details=show_tool_details,
            filter_tool_messages=filter_tool_messages,
            filter_thinking=filter_thinking,
        )

    def resolve_session_id(
        self,
        sender_id: str,
        channel_meta: Optional[dict] = None,
    ) -> str:
        if channel_meta and channel_meta.get("session_id"):
            return channel_meta["session_id"]
        return f"{self.channel}:{sender_id}"

    def build_agent_request_from_native(self, native_payload: Any) -> Any:
        payload = native_payload if isinstance(native_payload, dict) else {}
        channel_id = payload.get("channel_id") or self.channel
        sender_id = payload.get("sender_id") or ""
        content_parts = payload.get("content_parts") or []
        meta = payload.get("meta") or {}
        session_id = self.resolve_session_id(sender_id, meta)
        
        request = self.build_agent_request_from_user_content(
            channel_id=channel_id,
            sender_id=sender_id,
            session_id=session_id,
            content_parts=content_parts,
            channel_meta=meta,
        )
        request.channel_meta = meta
        return request

    async def send(
        self,
        to_handle: str,
        text: str,
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        if not self.enabled:
            return
        
        session_id = (meta or {}).get("session_id") or self.resolve_session_id(to_handle, meta)
        ws = _active_websockets.get(session_id)
        if ws:
            prefix = (meta or {}).get("bot_prefix", self.bot_prefix) or ""
            msg = f"{prefix}{text}" if prefix else text
            try:
                await ws.send_text(json.dumps({"type": "message", "content": msg}))
            except Exception as e:
                logger.error(f"WebSocket send failed for session {session_id}: {e}")

    async def send_content_parts(
        self,
        to_handle: str,
        parts: List[OutgoingContentPart],
        meta: Optional[Dict[str, Any]] = None,
    ) -> None:
        if not self.enabled:
            return

        session_id = (meta or {}).get("session_id") or self.resolve_session_id(to_handle, meta)
        ws = _active_websockets.get(session_id)
        if not ws:
            return

        text_parts = []
        for p in parts:
            t = getattr(p, "type", None)
            if t == ContentType.TEXT and getattr(p, "text", None):
                text_parts.append(p.text or "")
            elif t == ContentType.REFUSAL and getattr(p, "refusal", None):
                text_parts.append(p.refusal or "")
                
        body = "\n".join(text_parts) if text_parts else ""
        prefix = (meta or {}).get("bot_prefix", self.bot_prefix) or ""
        if prefix and body:
            body = prefix + "  " + body

        if body.strip():
            try:
                await ws.send_text(json.dumps({"type": "message", "content": body.strip()}))
            except Exception as e:
                logger.error(f"WebSocket send_content_parts failed for session {session_id}: {e}")

    async def start(self) -> None:
        if not self.enabled:
            logger.debug("websocket channel disabled")
            return
        logger.info("WebSocket channel started")

    async def stop(self) -> None:
        if not self.enabled:
            return
        logger.info("WebSocket channel stopped")
        # Disconnect all active websockets
        for session_id, ws in list(_active_websockets.items()):
            try:
                await ws.close()
            except Exception:
                pass
        _active_websockets.clear()
