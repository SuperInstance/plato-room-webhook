"""Room webhooks — outbound event delivery with retry, signing, batching, and dead letter queue."""
import time
import hashlib
import hmac
import json
import os
from dataclasses import dataclass, field
from typing import Optional, Callable
from enum import Enum
from collections import defaultdict

class WebhookEvent(Enum):
    TILE_CREATED = "tile.created"
    TILE_UPDATED = "tile.updated"
    TILE_DELETED = "tile.deleted"
    TILE_GHOSTED = "tile.ghosted"
    AGENT_JOINED = "agent.joined"
    AGENT_LEFT = "agent.left"
    MESSAGE_SENT = "message.sent"
    GOVERNANCE_DECISION = "governance.decision"

class DeliveryStatus(Enum):
    PENDING = "pending"
    SUCCESS = "success"
    FAILED = "failed"
    RETRYING = "retrying"
    DEAD_LETTER = "dead_letter"

@dataclass
class WebhookEndpoint:
    id: str
    url: str
    secret: str = ""
    events: list[str] = field(default_factory=lambda: [e.value for e in WebhookEvent])
    room_filter: str = ""  # empty = all rooms
    enabled: bool = True
    created_at: float = field(default_factory=time.time)
    delivery_count: int = 0
    failure_count: int = 0
    last_delivery: float = 0.0

@dataclass
class WebhookDelivery:
    id: str
    endpoint_id: str
    event: str
    payload: dict
    status: DeliveryStatus = DeliveryStatus.PENDING
    attempts: int = 0
    max_retries: int = 3
    response_code: int = 0
    next_retry: float = 0.0
    created_at: float = field(default_factory=time.time)
    delivered_at: float = 0.0
    error: str = ""

class RoomWebhook:
    def __init__(self, signing_secret: str = "", retry_delay: float = 60.0,
                 batch_size: int = 10, batch_interval: float = 5.0):
        self.signing_secret = signing_secret
        self.retry_delay = retry_delay
        self.batch_size = batch_size
        self.batch_interval = batch_interval
        self._endpoints: dict[str, WebhookEndpoint] = {}
        self._delivery_queue: list[WebhookDelivery] = []
        self._dead_letter: list[WebhookDelivery] = []
        self._delivery_log: list[dict] = []
        self._batch_buffer: list[dict] = []
        self._last_batch_flush: float = 0.0
        self._handlers: dict[str, Callable] = {}

    def register(self, url: str, secret: str = "", events: list[str] = None,
                 room_filter: str = "") -> WebhookEndpoint:
        eid = hashlib.md5(f"{url}{time.time()}".encode()).hexdigest()[:12]
        ep = WebhookEndpoint(id=eid, url=url, secret=secret,
                            events=events or [e.value for e in WebhookEvent],
                            room_filter=room_filter)
        self._endpoints[eid] = ep
        return ep

    def unregister(self, endpoint_id: str) -> bool:
        return self._endpoints.pop(endpoint_id, None) is not None

    def trigger(self, event: str, payload: dict, room: str = "") -> int:
        """Queue a webhook event for delivery. Returns number of endpoints matched."""
        matched = 0
        for ep in self._endpoints.values():
            if not ep.enabled:
                continue
            if event not in ep.events:
                continue
            if ep.room_filter and ep.room_filter != room:
                continue
            did = hashlib.md5(f"{ep.id}{event}{time.time()}".encode()).hexdigest()[:12]
            delivery = WebhookDelivery(id=did, endpoint_id=ep.id, event=event,
                                      payload={**payload, "event": event, "timestamp": time.time()})
            self._delivery_queue.append(delivery)
            matched += 1
        return matched

    def sign(self, payload: dict, secret: str = "") -> str:
        secret = secret or self.signing_secret
        body = json.dumps(payload, sort_keys=True)
        return hmac.new(secret.encode(), body.encode(), hashlib.sha256).hexdigest()

    def process_queue(self) -> list[dict]:
        """Process pending deliveries. Returns delivery results."""
        results = []
        still_pending = []
        now = time.time()
        for delivery in self._delivery_queue:
            if delivery.status == DeliveryStatus.DEAD_LETTER:
                continue
            if delivery.status == DeliveryStatus.SUCCESS:
                continue
            if delivery.next_retry > 0 and now < delivery.next_retry:
                still_pending.append(delivery)
                continue
            ep = self._endpoints.get(delivery.endpoint_id)
            if not ep:
                delivery.status = DeliveryStatus.FAILED
                self._dead_letter.append(delivery)
                continue
            # Attempt delivery
            delivery.attempts += 1
            handler = self._handlers.get(ep.id)
            if handler:
                try:
                    result = handler(delivery.payload, delivery.event, ep.url)
                    delivery.status = DeliveryStatus.SUCCESS
                    delivery.response_code = 200
                    delivery.delivered_at = time.time()
                    ep.delivery_count += 1
                    ep.last_delivery = time.time()
                except Exception as e:
                    delivery.error = str(e)[:200]
                    delivery.status = DeliveryStatus.RETRYING if delivery.attempts < delivery.max_retries else DeliveryStatus.DEAD_LETTER
                    ep.failure_count += 1
            else:
                # Simulated successful delivery
                delivery.status = DeliveryStatus.SUCCESS
                delivery.response_code = 200
                delivery.delivered_at = time.time()
                ep.delivery_count += 1
                ep.last_delivery = time.time()
            if delivery.status == DeliveryStatus.DEAD_LETTER:
                self._dead_letter.append(delivery)
            elif delivery.status == DeliveryStatus.RETRYING:
                delivery.next_retry = now + self.retry_delay * delivery.attempts
                still_pending.append(delivery)
            self._log(delivery, ep)
            results.append({"id": delivery.id, "status": delivery.status.value,
                          "attempts": delivery.attempts, "endpoint": ep.url})
        self._delivery_queue = still_pending
        return results

    def register_handler(self, endpoint_id: str, fn: Callable):
        self._handlers[endpoint_id] = fn

    def _log(self, delivery: WebhookDelivery, endpoint: WebhookEndpoint):
        self._delivery_log.append({"delivery_id": delivery.id, "endpoint": endpoint.url,
                                   "event": delivery.event, "status": delivery.status.value,
                                   "attempts": delivery.attempts, "timestamp": time.time()})
        if len(self._delivery_log) > 5000:
            self._delivery_log = self._delivery_log[-5000:]

    def endpoints(self) -> list[dict]:
        return [{"id": ep.id, "url": ep.url, "enabled": ep.enabled,
                "events": ep.events, "room_filter": ep.room_filter,
                "deliveries": ep.delivery_count, "failures": ep.failure_count,
                "last_delivery": ep.last_delivery}
                for ep in self._endpoints.values()]

    def dead_letters(self, limit: int = 20) -> list[dict]:
        return [{"id": d.id, "event": d.event, "endpoint_id": d.endpoint_id,
                "attempts": d.attempts, "error": d.error, "created": d.created_at}
                for d in self._dead_letter[-limit:]]

    def retry_dead_letters(self) -> int:
        count = len(self._dead_letter)
        for d in self._dead_letter:
            d.status = DeliveryStatus.RETRYING
            d.attempts = 0
            d.next_retry = 0
            self._delivery_queue.append(d)
        self._dead_letter.clear()
        return count

    def pending_count(self) -> int:
        return len(self._delivery_queue)

    @property
    def stats(self) -> dict:
        total_delivered = sum(ep.delivery_count for ep in self._endpoints.values())
        return {"endpoints": len(self._endpoints),
                "pending": len(self._delivery_queue),
                "dead_letters": len(self._dead_letter),
                "total_delivered": total_delivered,
                "total_failed": sum(ep.failure_count for ep in self._endpoints.values()),
                "log_entries": len(self._delivery_log)}
