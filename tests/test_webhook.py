"""Tests for plato-room-webhook — endpoint matching, signing, retry and dead letters."""
import pytest

from plato_room_webhook import DeliveryStatus, RoomWebhook, WebhookDelivery, WebhookEvent


@pytest.fixture
def webhook():
    return RoomWebhook(signing_secret="s3cret", retry_delay=0.0)


def test_register_endpoint(webhook):
    endpoint = webhook.register("https://example.test/hook")
    assert endpoint.id
    assert endpoint.url == "https://example.test/hook"
    assert endpoint.enabled is True
    assert endpoint.events == [e.value for e in WebhookEvent]


def test_unregister_endpoint(webhook):
    endpoint = webhook.register("https://example.test/hook")
    assert webhook.unregister(endpoint.id) is True
    assert webhook.unregister(endpoint.id) is False


def test_trigger_matches_all_endpoints_by_default(webhook):
    webhook.register("https://a.test/hook")
    webhook.register("https://b.test/hook")
    assert webhook.trigger(WebhookEvent.TILE_CREATED.value, {"content": "x"}) == 2


def test_trigger_respects_event_filter(webhook):
    webhook.register("https://a.test/hook", events=["tile.updated"])
    assert webhook.trigger(WebhookEvent.TILE_CREATED.value, {}) == 0


def test_trigger_respects_room_filter(webhook):
    webhook.register("https://a.test/hook", room_filter="room1")
    assert webhook.trigger(WebhookEvent.TILE_CREATED.value, {}, room="room2") == 0
    assert webhook.trigger(WebhookEvent.TILE_CREATED.value, {}, room="room1") == 1


def test_disabled_endpoint_is_skipped(webhook):
    endpoint = webhook.register("https://a.test/hook")
    endpoint.enabled = False
    assert webhook.trigger(WebhookEvent.TILE_CREATED.value, {}) == 0


def test_sign_is_deterministic(webhook):
    payload = {"b": 2, "a": 1}
    assert webhook.sign(payload) == webhook.sign(payload)
    assert len(webhook.sign(payload)) == 64


def test_sign_uses_endpoint_secret(webhook):
    payload = {"a": 1}
    assert webhook.sign(payload, secret="other") != webhook.sign(payload)


def test_process_queue_marks_success(webhook):
    webhook.register("https://a.test/hook")
    webhook.trigger(WebhookEvent.TILE_CREATED.value, {})
    results = webhook.process_queue()
    assert results[0]["status"] == "success"
    assert webhook.pending_count() == 0


def test_delivery_payload_carries_event(webhook):
    webhook.register("https://a.test/hook")
    webhook.trigger(WebhookEvent.TILE_CREATED.value, {"content": "x"})
    webhook.process_queue()
    assert webhook.stats["total_delivered"] == 1


def test_failing_handler_retries_then_dead_letters(webhook):
    endpoint = webhook.register("https://a.test/hook")

    def boom(payload, event, url):
        raise RuntimeError("endpoint down")

    webhook.register_handler(endpoint.id, boom)
    webhook.trigger(WebhookEvent.TILE_CREATED.value, {})

    assert webhook.process_queue()[0]["status"] == "retrying"
    assert webhook.process_queue()[0]["status"] == "retrying"
    assert webhook.process_queue()[0]["status"] == "dead_letter"
    assert len(webhook.dead_letters()) == 1
    assert webhook.dead_letters()[0]["error"] == "endpoint down"


def test_retry_dead_letters_requeues(webhook):
    endpoint = webhook.register("https://a.test/hook")

    def boom(payload, event, url):
        raise RuntimeError("endpoint down")

    webhook.register_handler(endpoint.id, boom)
    webhook.trigger(WebhookEvent.TILE_CREATED.value, {})
    for _ in range(3):
        webhook.process_queue()
    assert webhook.stats["dead_letters"] == 1
    assert webhook.retry_dead_letters() == 1
    assert webhook.stats["dead_letters"] == 0
    assert webhook.pending_count() == 1


def test_endpoints_listing(webhook):
    webhook.register("https://a.test/hook")
    listing = webhook.endpoints()
    assert len(listing) == 1
    assert listing[0]["url"] == "https://a.test/hook"


def test_stats(webhook):
    webhook.register("https://a.test/hook")
    webhook.trigger(WebhookEvent.TILE_CREATED.value, {})
    stats = webhook.stats
    assert stats["endpoints"] == 1
    assert stats["pending"] == 1
    assert stats["dead_letters"] == 0


def test_delivery_dataclass_defaults():
    delivery = WebhookDelivery(id="d1", endpoint_id="e1", event="tile.created", payload={})
    assert delivery.status is DeliveryStatus.PENDING
    assert delivery.max_retries == 3
