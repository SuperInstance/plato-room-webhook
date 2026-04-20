"""HTTP webhook system for room events."""
import json
import time
import hashlib
import hmac
from dataclasses import dataclass, field
from enum import Enum
from typing import Optional
from collections import defaultdict

class WebhookEvent(Enum):
    TILE_CREATED = "tile.created"
    TILE_UPDATED = "tile.updated"
    TILE_DELETED = "tile.deleted"
    AGENT_ENTERED = "agent.entered"
    AGENT_LEFT = "agent.left"
    ROOM_CREATED = "room.created"
    ALERT = "room.alert"

@dataclass
class WebhookDelivery:
    webhook_id: str
    event: str
    payload: dict
    status_code: int = 0
    success: bool = False
    attempted_at: float = field(default_factory=time.time)
    response: str = ""

@dataclass
class WebhookConfig:
    url: str
    events: list[str] = field(default_factory=lambda: list(WebhookEvent.__members__.values()))
    secret: str = ""
    enabled: bool = True
    room: str = ""
    headers: dict = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)

class RoomWebhook:
    def __init__(self):
        self._webhooks: dict[str, WebhookConfig] = {}
        self._deliveries: list[WebhookDelivery] = []
        self._delivery_log_size = 200

    def register(self, url: str, events: list[str] = None, secret: str = "",
                 room: str = "", headers: dict = None) -> str:
        wh_id = hashlib.sha256(f"{url}{time.time()}".encode()).hexdigest()[:12]
        config = WebhookConfig(url=url, events=events or [e.value for e in WebhookEvent],
                              secret=secret, room=room, headers=headers or {})
        self._webhooks[wh_id] = config
        return wh_id

    def unregister(self, wh_id: str) -> bool:
        return self._webhooks.pop(wh_id, None) is not None

    def trigger(self, event: str, payload: dict, room: str = "") -> list[WebhookDelivery]:
        deliveries = []
        for wh_id, config in self._webhooks.items():
            if not config.enabled:
                continue
            if config.room and config.room != room:
                continue
            if event not in config.events:
                continue
            body = json.dumps({"event": event, "payload": payload, "timestamp": time.time()})
            headers = {"Content-Type": "application/json", **config.headers}
            if config.secret:
                sig = hmac.new(config.secret.encode(), body.encode(), hashlib.sha256).hexdigest()
                headers["X-Webhook-Signature"] = f"sha256={sig}"
            delivery = WebhookDelivery(webhook_id=wh_id, event=event, payload=payload)
            # In production, this would make an HTTP request
            delivery.status_code = 200  # simulated
            delivery.success = True
            delivery.headers = headers
            self._deliveries.append(delivery)
            deliveries.append(delivery)
        if len(self._deliveries) > self._delivery_log_size:
            self._deliveries = self._deliveries[-self._delivery_log_size:]
        return deliveries

    def list_webhooks(self, room: str = "") -> list[dict]:
        results = []
        for wh_id, config in self._webhooks.items():
            if room and config.room != room:
                continue
            results.append({"id": wh_id, "url": config.url, "events": config.events,
                          "room": config.room, "enabled": config.enabled})
        return results

    def recent_deliveries(self, n: int = 20) -> list[WebhookDelivery]:
        return self._deliveries[-n:]

    @property
    def stats(self) -> dict:
        success = sum(1 for d in self._deliveries if d.success)
        return {"webhooks": len(self._webhooks),
                "deliveries": len(self._deliveries),
                "success_rate": success / len(self._deliveries) if self._deliveries else 0}
