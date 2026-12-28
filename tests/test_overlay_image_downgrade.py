"""Regression: non-vision image downgrade must not resolve the Matrix context twice."""

from __future__ import annotations

import asyncio
import importlib.util
import sys
import types
from pathlib import Path

from hermes_matrix.policies import HistoryBuffer


def _load_overlay_with_fake_gateway(monkeypatch):
    class FakePlatformConfig:
        pass

    class FakeNative:
        def __init__(self):
            self._user_id = "@worker:test"
            self.resolve_calls = 0
            self.text_calls = 0
            self.build_ctx = None
            self.build_content = None
            self.handled = []

        async def _is_dm_room(self, _room_id):
            return False

        async def _get_display_name(self, _room_id, _sender):
            return "alice"

        async def _resolve_message_context(
            self, room_id, sender, event_id, body, source_content, relates_to,
            mention_claimed=False, voice_gate=None,
        ):
            self.resolve_calls += 1
            return body, False, "group", None, "alice", {"room": room_id}

        async def _build_inbound_event(
            self, room_id, sender, event_id, body, source_content, relates_to,
            ctx=None, **extra,
        ):
            self.build_ctx = ctx
            self.build_content = source_content
            return types.SimpleNamespace(message_type="text", raw_message=None)

        async def _handle_text_message(self, *args, **kwargs):
            self.text_calls += 1

        async def handle_message(self, event):
            self.handled.append(event)

    gateway = types.ModuleType("gateway")
    gateway_config = types.ModuleType("gateway.config")
    gateway_config.PlatformConfig = FakePlatformConfig
    gateway_platforms = types.ModuleType("gateway.platforms")
    gateway_event = types.ModuleType("gateway.platforms.event")
    gateway_event.MessageType = types.SimpleNamespace(TEXT="text", COMMAND="command")
    gateway_platforms.event = gateway_event
    gateway_platforms_adapter = types.ModuleType("gateway.platforms.matrix")
    gateway_platforms_matrix_adapter = types.ModuleType("gateway.platforms.matrix.adapter")
    gateway_platforms_matrix_adapter.MatrixAdapter = FakeNative

    plugin = types.ModuleType("plugins")
    plugin_platforms = types.ModuleType("plugins.platforms")
    plugin_matrix = types.ModuleType("plugins.platforms.matrix")
    plugin_matrix_adapter = types.ModuleType("plugins.platforms.matrix.adapter")
    plugin_matrix_adapter.MatrixAdapter = FakeNative

    monkeypatch.setitem(sys.modules, "gateway", gateway)
    monkeypatch.setitem(sys.modules, "gateway.config", gateway_config)
    monkeypatch.setitem(sys.modules, "gateway.platforms", gateway_platforms)
    monkeypatch.setitem(sys.modules, "gateway.platforms.event", gateway_event)
    monkeypatch.setitem(sys.modules, "gateway.platforms.matrix", gateway_platforms_adapter)
    monkeypatch.setitem(sys.modules, "gateway.platforms.matrix.adapter", gateway_platforms_matrix_adapter)
    monkeypatch.setitem(sys.modules, "plugins", plugin)
    monkeypatch.setitem(sys.modules, "plugins.platforms", plugin_platforms)
    monkeypatch.setitem(sys.modules, "plugins.platforms.matrix", plugin_matrix)
    monkeypatch.setitem(sys.modules, "plugins.platforms.matrix.adapter", plugin_matrix_adapter)

    overlay_path = Path(__file__).resolve().parents[1] / "src" / "hermes_matrix" / "overlay_adapter.py"
    spec = importlib.util.spec_from_file_location("test_overlay_target", overlay_path)
    module = importlib.util.module_from_spec(spec)
    assert spec.loader is not None
    spec.loader.exec_module(module)
    return module, FakeNative


def test_nonvision_image_downgrade_resolves_context_once(monkeypatch):
    module, fake_native = _load_overlay_with_fake_gateway(monkeypatch)
    adapter = object.__new__(module.MatrixAdapter)

    class Allow:
        def permits(self, _sender, is_dm=False):
            return True

    adapter._dual_allow = Allow()
    adapter._dashboard_approvals = module.MatrixApprovals(adapter._send_dashboard_approval)
    adapter._history = HistoryBuffer(limit=10)
    adapter._history.record("!room", "bob", "prior group context")
    adapter._vision_enabled = False
    adapter._text_batch_delay_seconds = 0
    fake_native.__init__(adapter)

    asyncio.run(adapter._handle_media_message(
        "!room", "@alice:server", "$event", 0.0,
        {"msgtype": "m.image", "body": "photo.png"},
        {}, "m.image",
    ))

    assert adapter.resolve_calls == 1
    assert adapter.text_calls == 0
    assert adapter.build_ctx is not None
    resolved_body = adapter.build_ctx[0]
    assert "prior group context" in resolved_body
    assert "[User sent an image" in resolved_body
    assert adapter.build_content["msgtype"] == "m.text"
    assert len(adapter.handled) == 1


def test_explicit_filename_and_caption_stay_separate_on_concurrent_events(monkeypatch):
    module, native = _load_overlay_with_fake_gateway(monkeypatch)
    adapter = object.__new__(module.MatrixAdapter)
    adapter._vision_enabled = True
    files = {}

    async def cache(self, url, event_id, encrypted, kind, mime, voice, body):
        files[event_id] = body

    async def build(self, room, sender, eid, body, raw, rel, ctx=None, **extra):
        # The SDK guesses that a body ending in an image suffix is a bare filename.
        return types.SimpleNamespace(text="" if body.endswith(".png") else body)

    async def receive(self, room, sender, eid, ts, raw, rel, kind, **kw):
        await asyncio.sleep(0)
        await self._download_and_cache_media("mxc://test/media", eid, None, kind, "", False, raw["body"])
        return await self._build_inbound_event(
            room, sender, eid, raw["body"], raw, rel, ctx=(raw["body"],), media_msgtype=kind)

    monkeypatch.setattr(native, "_download_and_cache_media", cache, raising=False)
    monkeypatch.setattr(native, "_build_inbound_event", build)
    monkeypatch.setattr(native, "_handle_media_message", receive, raising=False)

    async def run():
        def send(eid, kind, body, name):
            return adapter._handle_media_message(
                "!room", "@alice:test", eid, 0, {"msgtype": kind, "filename": name, "body": body}, {}, kind)
        await asyncio.gather(
            send("$one", "m.file", "Summarize the rows", "table.csv"),
            send("$two", "m.file", "Keep the slides", "talk.pptx"),
        )
        assert files == {"$one": "table.csv", "$two": "talk.pptx"}
        raw = {"msgtype": "m.image", "filename": "input.png", "body": "另存为 final.png"}
        event = await adapter._build_inbound_event(
            "!room", "@alice:test", "$three", raw["body"], raw, {},
            ctx=(raw["body"],), media_msgtype="m.image")
        assert event.text == raw["body"]
        await adapter._download_and_cache_media("mxc://test/id", "$one", None, "m.file", "", False, "plain.txt")
        assert files["$one"] == "plain.txt"

    asyncio.run(run())


def test_media_caption_is_not_an_approval(monkeypatch):
    module, native = _load_overlay_with_fake_gateway(monkeypatch)
    adapter = object.__new__(module.MatrixAdapter)
    native.__init__(adapter)
    adapter._dual_allow = types.SimpleNamespace(permits=lambda *args, **kwargs: True)
    adapter._dashboard_approvals = module.MatrixApprovals(adapter._send_dashboard_approval)
    adapter._history = HistoryBuffer(limit=5)
    caption = "/agentteams-approval approve request context"
    for kind in ("m.file", "m.image", "m.text"):
        result = asyncio.run(adapter._resolve_message_context(
            "!room", "@alice:test", "$" + kind, caption, {"body": caption, "msgtype": kind}, {}))
        if kind == "m.text":
            assert result is None
        else:
            assert result and caption in result[0]


def test_live_cached_document_is_not_advertised_as_inline(monkeypatch):
    module, native = _load_overlay_with_fake_gateway(monkeypatch)
    adapter = object.__new__(module.MatrixAdapter)

    async def build(*args, **kwargs):
        return types.SimpleNamespace(text="Read the report", media_urls=["/cache/report.csv"])

    monkeypatch.setattr(native, "_build_inbound_event", build)
    event = asyncio.run(adapter._build_inbound_event(
        "!room", "@alice:test", "$csv", "Read the report", {"filename": "data.csv"}, {},
        media_msgtype="m.file"))
    assert event.media_text_inlined == [False]
