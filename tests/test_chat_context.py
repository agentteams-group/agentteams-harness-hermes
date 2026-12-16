from types import SimpleNamespace as Obj
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock, Mock

from hermes_matrix.chat_context import RoomContext


class ContextTests(IsolatedAsyncioTestCase):
    def setUp(self):
        self.room = "!room:test"
        self.source = Obj(platform=Obj(value="matrix"), chat_id=self.room, thread_id=None)
        self.entry = Obj(origin=self.source, session_key="dm", session_id="one",
                         last_prompt_tokens=101, suspended=False, expiry_finalized=False)
        store = Obj(list_sessions=lambda: [self.entry])
        self.runner = Obj(session_store=store, _session_key_for_source=lambda _: "dm",
                          _resident_agent_for=lambda _: None,
                          _resolve_context_figures=AsyncMock(return_value=(101, 200, "model", "")),
                          _is_session_running=Mock(return_value=False),
                          _handle_compress_command=AsyncMock())
        self.adapter = Obj(_message_handler=Obj(__self__=self.runner), _active_sessions={})
        self.ctx = RoomContext(self.adapter)

    async def test_zero_usage_keeps_the_native_window(self):
        self.runner._resolve_context_figures.return_value = (0, 4096, "model", "")
        self.assertEqual(await self.ctx.request(self.room, "get"),
                         dict(status="unavailable", used_tokens=0, window_tokens=4096))

    async def test_exact_room(self):
        self.assertEqual(await self.ctx.request(self.room, "get"),
                         dict(status="ready", used_tokens=101, window_tokens=200))
        for other in ("!other:test", "!ROOM:test"):
            self.assertEqual((await self.ctx.request(other, "compact"))["status"], "unavailable")
        self.source.thread_id = "$event"
        self.assertEqual((await self.ctx.request(self.room, "compact"))["status"], "unavailable")

    async def test_queued_cancel_and_rebind(self):
        self.runner._is_session_running.return_value = True
        self.assertEqual((await self.ctx.request(self.room, "compact"))["status"], "queued")
        self.assertEqual((await self.ctx.request(self.room, "cancel"))["status"], "busy")
        await self.ctx.request(self.room, "compact")
        self.entry.session_id = "changed"
        self.runner._is_session_running.return_value = False
        await self.ctx.jobs["dm"]
        self.runner._handle_compress_command.assert_not_called()

    async def test_owning_gateway_command_once(self):
        async def compact(event):
            self.assertEqual(event.get_command_args(), "")
            self.assertIs(event.source, self.source)
            self.entry.session_id = "child"
        self.runner._handle_compress_command.side_effect = compact
        for _ in range(2):
            self.assertEqual((await self.ctx.request(self.room, "compact"))["status"], "compacting")
        await self.ctx.jobs["dm"]
        self.runner._handle_compress_command.assert_awaited_once()

    async def test_managed_or_ambiguous_read_only(self):
        self.adapter._shared_sync = object()
        self.assertTrue((await self.ctx.request(self.room, "compact"))["read_only"])
        self.runner._handle_compress_command.assert_not_called()
        self.runner.session_store.list_sessions = lambda: [self.entry, self.entry]
        self.assertEqual((await self.ctx.request(self.room, "compact"))["status"], "unavailable")
