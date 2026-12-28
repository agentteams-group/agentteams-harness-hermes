"""Pinned Hermes executor and gateway boundaries, with fixture transport and authority."""
import hashlib
import os
from pathlib import Path
import tempfile
import unittest
from types import MethodType, SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from agent.tool_dispatch_helpers import make_tool_result_message
from task_recovery import RecoveryConflict
from hermes_matrix.message_execution import PendingInputs, execute_tools


class OrdinaryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.key = "durable-key"
        self.identity = {"event_key": self.key, "generation": 2, "instance_id": "container", "process_id": "process"}
        self.matrix = Mock()
        self.matrix.load.return_value = {"state": {"pending": [self.key], "rooms": {}}}
        self.entry = {"input": {"sender": "@person:test", "content": {"msgtype": "m.text", "body": "hello"}},
                      "event_id": "$source", "room_id": "!room:test", "intent": "message"}
        self.matrix.input.return_value = self.entry
        self.saved = {"input": self.entry, "recovery": "deliver", "identity": self.identity,
                      "execution": {"state": "active", "checkpoint": {"version":1,"delivery": "pending", "reply_txn": "same-txn", "result":{"size":len(b"durable answer"),"sha256":hashlib.sha256(b"durable answer").hexdigest()},"reply_attempt":{"state":"sending","user_id":"@worker:test","device_id":"A"}}},
                      "saved_result": "durable answer"}
        self.matrix.message.return_value = self.saved
        self.matrix.message_claim.return_value = self.saved
        self.matrix.message_delivered.return_value = {"recovery": "done"}
        self.client = SimpleNamespace(mxid="@worker:test", whoami=AsyncMock(return_value=SimpleNamespace(user_id="@worker:test",device_id="A")), get_joined_rooms=AsyncMock(return_value=["!room:test"]),
            send_message_event=AsyncMock(side_effect=[TimeoutError("ACK lost"), "$canonical"]))
        self.adapter = SimpleNamespace(_client=self.client, _dual_allow=Mock(), _is_dm_room=AsyncMock(return_value=True),
            _is_allowed_matrix_room_event=AsyncMock(return_value=True), _is_self_sender=Mock(return_value=False),
            _is_sender_authorized=Mock(return_value=True), _is_system_or_bridge_sender=Mock(return_value=False), _ignored_user_patterns=[],
            handle_message=AsyncMock())
        self.ordinary = PendingInputs(self.adapter, self.matrix)
        self.adapter._task_runs = {}

    async def test_idle_polls_skip_known_context_but_retry_mutable_work(self):
        keys = [str(i) for i in range(137)]
        state = self.matrix.load.return_value
        state["input_batch"] = True
        state["state"]["pending"] = keys + [self.key]
        def batch(requested):
            return {k: self.entry if k == self.key else dict(self.entry, intent="context") for k in requested}
        self.matrix.read_batch.side_effect = batch
        self.matrix.message.side_effect = [AttributeError("transient"), self.saved]
        self.client.send_message_event.side_effect = ["$done"]
        await self.ordinary.drain()
        self.matrix.message_claim.assert_not_called()
        await self.ordinary.drain()
        self.matrix.read_batch.assert_called_with([self.key])
        self.matrix.message_delivered.assert_called_once()
        state["state"]["pending"] = []
        await self.ordinary.drain()
        state["state"]["pending"] = keys[:1]
        await self.ordinary.drain()
        self.matrix.read_batch.assert_called_with(keys[:1])

    async def test_transient_send_error_reuses_saved_reply(self):
        self.client.send_message_event.side_effect = [AttributeError("temporary"), "$canonical"]
        await self.ordinary.drain()
        self.matrix.message_delivered.assert_not_called()
        await self.ordinary.drain()
        self.adapter.handle_message.assert_not_awaited()
        self.assertEqual([call.kwargs["txn_id"] for call in self.client.send_message_event.await_args_list],
                         ["same-txn", "same-txn"])
        self.matrix.message_delivered.assert_called_once_with(self.identity, "$canonical")

    async def test_resume_reloads_only_recent_same_room_context_before_claim(self):
        state = self.matrix.load.return_value
        state["input_batch"] = True
        keys = ["old", "a", "other", "b"]
        state["state"]["pending"] = keys
        self.adapter._user_id = "@worker:test"
        self.adapter._history = SimpleNamespace(limit=2)
        self.ordinary.resume = AsyncMock()
        self.matrix.message.return_value = self.matrix.message_claim.return_value = dict(self.saved, recovery="resume")

        def batch(requested):
            return {k: self.entry if k == self.key else dict(self.entry, intent="context", event_id=k,
                    room_id="!other:test" if k == "other" else "!room:test") for k in requested}

        self.matrix.read_batch.side_effect = batch
        await self.ordinary.drain()
        state["state"]["pending"] = keys + [self.key]
        with patch("hermes_matrix.task_inputs.steer", AsyncMock(return_value=None)), \
                patch("hermes_matrix.message_execution.requires_room_history", return_value=True):
            self.matrix.read_batch.side_effect = [batch([self.key]), AttributeError("interrupted")]
            await self.ordinary.drain()
            self.matrix.message_claim.assert_not_called()
            self.matrix.read_batch.side_effect = batch
            await self.ordinary.drain()
        self.matrix.read_batch.assert_called_with(["a", "b"])
        self.assertEqual([row["event_id"] for row in self.ordinary.resume.await_args.args[-1]], ["a", "b"])

    async def test_missing_client_during_restart_leaves_unclaimed_input(self):
        self.adapter._client = None
        with patch('hermes_matrix.message_execution.logger.warning') as warning:
            await self.ordinary.drain()
        warning.assert_not_called()
        self.matrix.message_claim.assert_not_called()

    def test_no_internal_silence_diagnostic_in_public_reply(self):
        from hermes_matrix.message_execution import public_reply
        from gateway.run_turn import _unexpected_silence_reply
        marker = _unexpected_silence_reply()
        self.assertEqual(public_reply(marker, True), "NO_REPLY")
        self.assertIn("未生成", public_reply(marker, False))
        self.assertEqual(public_reply("Mention: " + marker, False), "Mention: " + marker)

    async def test_pending_task_steer_does_not_spend_ordinary_attempts(self):
        self.matrix.message.return_value = {**self.saved, "recovery": "resume"}
        with patch("hermes_matrix.task_inputs.steer", new=AsyncMock(side_effect=[False, True, True, True])) as steer:
            for _ in range(4):
                await self.ordinary.drain()
            self.matrix.message_claim.assert_not_called()
            self.client.send_message_event.assert_not_awaited()
            assert steer.await_count == 4
        await self.ordinary.drain()
        self.matrix.message_claim.assert_called_once_with(self.key)

    async def test_restart_retries_same_saved_bytes_and_txn_without_inference(self):
        await self.ordinary.drain()
        self.matrix.message_delivered.assert_not_called()
        await self.ordinary.drain()
        self.adapter.handle_message.assert_not_awaited()
        sends = self.client.send_message_event.await_args_list
        self.assertEqual(len(sends), 2)
        for args, kwargs in sends:
            self.assertEqual(args[2]["body"], "durable answer")
            self.assertEqual(args[2]["m.relates_to"]["m.in_reply_to"]["event_id"], "$source")
            self.assertEqual(kwargs["txn_id"], "same-txn")
        self.matrix.message_delivered.assert_called_once_with(self.identity, "$canonical")

    async def test_changed_device_recovers_original_event_and_never_resends(self):
        from mautrix.types import Event
        reply = Event.deserialize({"room_id":"!room:test","type":"m.room.message","event_id":"$canonical",
            "sender":"@worker:test","origin_server_ts":12345,"content":{"msgtype":"m.text","body":"durable answer","org.agentteams.reply_txn":"same-txn"}})
        self.client.whoami.return_value.device_id = "B"
        self.client.get_messages = AsyncMock(return_value=SimpleNamespace(events=[reply],end=None))
        await self.ordinary.drain()
        self.client.send_message_event.assert_not_awaited()
        self.matrix.message_delivered.assert_called_once_with(self.identity, "$canonical")
        self.matrix.message_delivered.reset_mock()
        # A newer sender always stores its canonical marker in content. A
        # device-scoped unsigned transaction from another session is ambiguous.
        unmarked = Event.deserialize({"room_id":"!room:test","type":"m.room.message","event_id":"$decoy",
            "sender":"@worker:test","origin_server_ts":12346,"content":{"msgtype":"m.text","body":"durable answer"},
            "unsigned":{"transaction_id":"same-txn"}})
        self.client.get_messages.return_value.events = [unmarked]
        await self.ordinary.drain()
        self.matrix.message_delivered.assert_not_called()
        self.client.get_messages.return_value.events = [reply]
        reply.sender = "@other:test"
        await self.ordinary.drain()
        self.matrix.message_delivered.assert_not_called()
        self.client.send_message_event.assert_not_awaited()

    async def test_reassigned_room_or_unknown_outcome_never_dispatches(self):
        self.client.get_joined_rooms.return_value = []
        await self.ordinary.drain()
        self.matrix.message_claim.assert_not_called()
        self.client.get_joined_rooms.return_value = ["!room:test"]
        self.matrix.message.return_value = {**self.saved, "recovery": "verify"}
        self.matrix.message_claim.return_value = {**self.saved, "recovery": "verify"}
        await self.ordinary.drain()
        self.client.send_message_event.assert_not_awaited()
        self.adapter.handle_message.assert_not_awaited()

    async def test_empty_sync_recovers_verified_assignment_with_a_room_gap(self):
        self.adapter._user_id = "@worker:test"
        self.adapter._recover_tasks = AsyncMock()
        self.entry.update(intent="task_notification", work={"kind":"task", "team_id":"team", "task_id":"T"})
        packet = {"meta":{"teamharness_coordination":{"kind":"task_assigned","task_id":"T"}}}
        room = {"gaps": ["older-page"], "backfill": {"older-page": {"from_token": "older-page"}}}
        self.matrix.load.return_value["state"]["rooms"] = {"!room:test":room}
        with patch("task_coordination.notification", return_value=packet) as verified:
            await self.ordinary.drain()
            self.adapter._recover_tasks.assert_awaited_once()
            recovered = self.adapter._recover_tasks.await_args
            self.assertEqual(recovered.args, ("T",))
            self.assertEqual(recovered.kwargs["only_team"], "team")
            self.assertEqual(recovered.kwargs["source_event"].event_id, "$source")
            self.assertEqual(verified.call_args.args, (self.entry["input"]["content"], "!room:test", "@person:test", "@worker:test"))
            self.assertEqual(verified.call_args.kwargs, {"event_id": "$source"})
            self.entry["native_commit"] = {"runtime":"hermes"}
            await self.ordinary.drain()
            self.adapter._recover_tasks.assert_awaited_once()
        self.client.send_message_event.assert_not_awaited()

    async def test_empty_sync_resumes_verified_leader_control_once_with_a_room_gap(self):
        self.adapter._user_id = "@worker:test"
        self.adapter._dispatch_coordination = AsyncMock(return_value=True)
        self.entry.update(intent="control")
        self.entry["input"]["type"] = "m.room.message"
        self.entry["input"]["content"]["org.agentteams.coordination"] = {}
        room = {"gaps": ["older-page"], "backfill": {"older-page": {"from_token": "older-page"}}}
        self.matrix.load.return_value["state"]["rooms"] = {"!room:test": room}
        packet = {"text": "Canonical handoff", "meta": {"teamharness_coordination": {"kind": "handoff"}}}
        with patch("task_coordination.notification", return_value=packet) as verified:
            await self.ordinary.drain()
            self.adapter._dispatch_coordination.assert_awaited_once()
            self.assertEqual(verified.call_count, 2)
            await self.ordinary.drain()
            self.adapter._dispatch_coordination.assert_awaited_once()
        self.matrix.message_claim.assert_not_called()

    async def test_control_recovery_ignores_committed_or_unverified_packets(self):
        self.adapter._user_id = "@worker:test"
        self.adapter._dispatch_coordination = AsyncMock(return_value=True)
        self.entry.update(intent="control", native_commit={"runtime": "hermes"})
        self.entry["input"]["content"]["org.agentteams.coordination"] = {}
        with patch("task_coordination.notification") as verified:
            await self.ordinary.drain()
            verified.assert_not_called()
        self.entry.pop("native_commit")
        from task_coordination import IgnoredNotification
        with patch("task_coordination.notification", side_effect=IgnoredNotification("stale")):
            await self.ordinary.drain()
        self.adapter._dispatch_coordination.assert_not_awaited()

    async def test_quiet_start_builds_native_session_from_current_checkpoint(self):
        await self._quiet_start()

    async def test_quiet_start_recovers_document_before_admission(self):
        from gateway.platforms.event import MessageType
        self.entry["input"]["content"] = {
            "msgtype": "m.file", "body": "Read the ID and name the output report.csv",
            "filename": "sales.csv", "url": "mxc://test/sales",
            "info": {"mimetype": "text/csv", "size": 8},
        }
        self.client.download_media = AsyncMock(return_value=b"id\n1234\n")
        event = await self._quiet_start(media=True)
        self.assertEqual(event.message_type, MessageType.DOCUMENT)
        self.assertEqual(event.media_types, ["text/csv"])
        from gateway.run_inbound import GatewayInboundMixin
        note = GatewayInboundMixin._prepend_inbound_document_notes(event, event.text)
        self.assertIn("not inlined", note)
        self.assertNotIn("included below", note)
        self.assertIn("report.csv", event.text)
        self.assertNotIn("mxc://", event.text)
        self.client.download_media.assert_awaited_once_with("mxc://test/sales")

    async def test_recovered_media_preserves_native_decryption_and_download_limits(self):
        from gateway.config import PlatformConfig
        from gateway.platforms.event import MessageEvent, MessageType
        from hermes_matrix.overlay_adapter import MatrixAdapter
        from mautrix.crypto.attachments import encrypt_attachment
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"HERMES_HOME": tmp}):
            adapter = MatrixAdapter(PlatformConfig(enabled=True))
            adapter._client = self.client
            raw = b"hello from an encrypted document"
            ciphertext, metadata = encrypt_attachment(raw)
            self.client.download_media = AsyncMock(return_value=ciphertext)
            content = {"msgtype": "m.file", "body": "Read this", "filename": "example.txt",
                       "file": {**metadata.serialize(), "url": "mxc://test/secret"}}
            event = MessageEvent(text="", message_id="$file")
            await adapter.restore_media(event, content)
            self.assertEqual(event.message_type, MessageType.DOCUMENT)
            self.assertEqual(event.text, "Read this")
            self.assertEqual(Path(event.media_urls[0]).read_bytes(), raw)
            self.client.download_media.reset_mock()
            for invalid in ({"url": "https://example.org/blocked"},
                            {"url": "mxc://test/big", "info": {"size": adapter._max_media_bytes + 1}},
                            {"file": {"url": "https://example.org/blocked"}}):
                with self.assertRaises(RecoveryConflict):
                    await adapter.restore_media(event, {"msgtype": "m.file", **invalid})
            self.client.download_media.assert_not_awaited()
            self.client.download_media.return_value = None
            with self.assertRaises(RecoveryConflict):
                await adapter.restore_media(event, content)
            adapter._vision_enabled = False
            image = MessageEvent(text="", message_id="$image")
            await adapter.restore_media(image, {"msgtype": "m.image", "body": "save as out.png"})
            self.assertIn("save as out.png", image.text)
            self.assertEqual(image.message_type, MessageType.TEXT)
            self.assertFalse(image.media_urls)
            self.client.download_media.assert_awaited_once()

    async def test_fresh_session_restores_verified_prior_request_and_reply(self):
        from worker_matrix_state import matrix_event_key
        room, sender = "!room:test", "@person:test"
        def text(eid, user, body, **extra):
            return {"room_id": room, "event_id": eid, "type": "m.room.message", "sender": user,
                    "origin_server_ts": 1, "content": {"msgtype": "m.text", "body": body, **extra}}
        request = text("$request", sender, "Use Juniper by default")
        reply = text("$reply", "@worker:test", "READY", **{"m.relates_to": {"m.in_reply_to": {"event_id": "$request"}}})
        other = text("$other", "@other:test", "Other sender")
        thread = text("$thread", sender, "Different thread", **{"m.relates_to": {"rel_type": "m.thread", "event_id": "$topic"}})
        self.client.crypto = None
        self.client.api = SimpleNamespace(request=AsyncMock(return_value={
            "event": text("$source", sender, "go"), "events_before": [
                text("$forged", sender, "Changed"), thread, other, reply, request]}))
        earlier = {}
        for source in (request, other, thread):
            eid = source["event_id"]
            earlier[matrix_event_key(room, eid)] = dict(self.entry, event_id=eid, input=source)
        earlier[matrix_event_key(room, "$request")]["execution"] = {"checkpoint": {"delivery": "delivered",
            "reply_event": "$reply", "result": {"sha256": hashlib.sha256(b"READY").hexdigest()}}}
        self.matrix.input.side_effect = lambda k: self.entry if k == self.key else earlier.get(k)
        self.matrix.batch_enabled = False
        with patch("hermes_matrix.message_execution.requires_room_history", return_value=True):
            event = await self._quiet_start(context=True)
        self.assertIn("Use Juniper by default", event.text)
        self.assertIn("READY", event.text)
        self.assertNotIn("Changed", event.text)
        self.assertNotIn("Different thread", event.text)
        self.assertNotIn("Other sender", event.text)
        self.assertTrue(event.text.endswith("go"))

    async def _quiet_start(self, media=False, context=False):
        from gateway.config import GatewayConfig, PlatformConfig
        from gateway.run import GatewayRunner
        from gateway.session import SessionStore
        from hermes_matrix.overlay_adapter import MatrixAdapter
        from hermes_matrix.session_cache import session_fingerprint
        import time
        with tempfile.TemporaryDirectory() as tmp, patch.dict(os.environ, {"HERMES_HOME": tmp}):
            adapter = MatrixAdapter(PlatformConfig(enabled=True))
            adapter._user_id, adapter._client = "@worker:test", self.client
            adapter._is_dm_room = AsyncMock(return_value=False)
            adapter._is_allowed_matrix_room_event = AsyncMock(return_value=True)
            adapter._is_sender_authorized = Mock(return_value=True)
            adapter._dual_allow = Mock()
            runner = GatewayRunner.__new__(GatewayRunner)
            runner.config = SimpleNamespace(multiplex_profiles=False)
            runner.session_store = SessionStore(Path(tmp) / "sessions", GatewayConfig())
            runner._is_session_running = Mock(return_value=False)
            runner._evict_cached_agent = Mock()
            admitted = []
            async def handle(_runner, event):
                event._gateway_accepted = True
                admitted.append(event)
            adapter._message_handler = adapter.handle_message = MethodType(handle, runner)
            ordinary = PendingInputs(adapter, self.matrix)
            self.matrix.recovery.process = "process"
            claim = {**self.saved, "recovery": "resume", "checkpoint_digest": "current",
                     "resume_text": "Step one verified. Continue at two."}
            claim["execution"] = {**self.identity, "checkpoint": {"version": 2}}
            self.matrix.message.return_value = self.matrix.message_claim.return_value = self.matrix.message_current.return_value = claim
            view = {"runtime": "hermes", "instance_id": "container", "generation": 2,
                    "checkpoint_version": 2, "checkpoint_digest": "current", "config_generation": 3,
                    "etag": "", "cache": None, "compatible": False}
            self.matrix.recovery.request.return_value = view
            if context:
                adapter._shared_sync = SimpleNamespace(prompt_inputs=None)
                claim["execution"]["checkpoint"] = None
                claim["resume_text"] = "go"
            await ordinary.drain()
            self.assertEqual(len(admitted), 1)
            first = admitted[-1]
            self.assertEqual(first.message_id, "$source")
            if context:
                return first
            if media:
                self.assertEqual(len(first.media_urls), 1)
                path = Path(first.media_urls[0])
                self.assertTrue(path.name.endswith("sales.csv"))
                self.assertEqual(path.read_bytes(), b"id\n1234\n")
                return first
            self.assertEqual(first.text, claim["resume_text"])
            self.assertFalse(first.allow_gateway_control)
            self.assertFalse(first.internal)
            native = first._agentteams_message.session
            db = runner.session_store._db_for_key(native.session_key)
            db.append_message(native.session_id, "user", "durable source")
            view.update(cache={"runtime":"hermes", "native_ref":native.session_id,
                "native_digest":session_fingerprint(runner.session_store, native),
                "expires_at": time.time()+3600, "checkpoint_digest":"current",
                "checkpoint_version":2, "config_generation":3}, compatible=True)
            for current in (True, False):
                if not current:
                    db.append_message(native.session_id, "assistant", "uncheckpointed stale context")
                runner.session_store = SessionStore(Path(tmp) / "sessions", GatewayConfig())
                await PendingInputs(adapter, self.matrix).drain()
                selected = admitted[-1]._agentteams_message.session
                self.assertEqual(selected.session_id == native.session_id, current)
            self.assertEqual(len(admitted), 3)
            self.client.send_message_event.assert_not_awaited()

    def test_sdk_pairs_real_tool_results_and_fences_unknown_timeout(self):
        call = SimpleNamespace(id="call", function=SimpleNamespace(name="terminal", arguments='{"command":"pwd"}'))
        assistant = SimpleNamespace(tool_calls=[call])
        self.matrix.message_begin_tools.return_value = "op-id"
        for disposition in (None, "unknown"):
            with self.subTest(disposition=disposition):
                self.matrix.reset_mock()
                rows = []
                def native(agent, assistant, messages, task, iteration):
                    self.matrix.message_begin_tools.assert_called_once()
                    self.matrix.message_finish_tools.assert_not_called()
                    messages.append(make_tool_result_message("terminal", "actual-native-return", "call", effect_disposition=disposition))
                if disposition == "unknown":
                    with self.assertRaises(RecoveryConflict):
                        execute_tools(self.matrix, self.identity, native, None, assistant, rows, "task", 1)
                    self.matrix.message_finish_tools.assert_not_called()
                else:
                    execute_tools(self.matrix, self.identity, native, None, assistant, rows, "task", 1)
                    self.matrix.message_finish_tools.assert_called_once_with(self.identity, "op-id", [{"id":"call","content":"actual-native-return"}])


if __name__ == "__main__":
    unittest.main()
