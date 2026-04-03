# -*- coding: utf-8 -*-
"""WebSocket API router."""
import logging
import json
from typing import Dict

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from ..channels.websocket.channel import _active_websockets
from agentscope_runtime.engine.schemas.agent_schemas import ContentType, TextContent

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/channels/websocket", tags=["websocket"])

@router.websocket("/ws/{session_id}")
async def websocket_endpoint(websocket: WebSocket, session_id: str):
    await websocket.accept()
    _active_websockets[session_id] = websocket
    logger.info(f"WebSocket connected for session: {session_id}")
    
    try:
        # Get multi-agent manager from app state
        app = websocket.app
        multi_agent_manager = getattr(app.state, "multi_agent_manager", None)
        if not multi_agent_manager:
            await websocket.send_text(json.dumps({"error": "Multi-agent manager not initialized"}))
            await websocket.close()
            return

        # Default to 'default' agent, or we could accept it as a query param or header
        agent_id = websocket.headers.get("x-agent-id") or websocket.query_params.get("agent_id") or "default"
        workspace = await multi_agent_manager.get_agent(agent_id)
        channel_manager = workspace.channel_manager

        while True:
            data = await websocket.receive_text()
            try:
                parsed = json.loads(data)
                text = parsed.get("text", "")
            except json.JSONDecodeError:
                text = data

            if not text.strip():
                continue

            # Create native payload
            payload = {
                "channel_id": "websocket",
                "sender_id": session_id,
                "content_parts": [TextContent(type=ContentType.TEXT, text=text)],
                "meta": {
                    "session_id": session_id,
                    "user_id": session_id,
                }
            }
            
            # Enqueue payload to ChannelManager
            channel_manager.enqueue("websocket", payload)

    except WebSocketDisconnect:
        logger.info(f"WebSocket disconnected for session: {session_id}")
    except Exception as e:
        logger.error(f"WebSocket error for session {session_id}: {e}")
    finally:
        if session_id in _active_websockets:
            del _active_websockets[session_id]
