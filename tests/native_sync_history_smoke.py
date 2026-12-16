"""Pinned Hermes/mautrix history decoding and policy with fixture HTTP and authority."""
import asyncio
import copy
import json
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from mautrix.types import Event
from hermes_matrix.sync_history import recover_history
from task_recovery import RecoveryConflict
from worker_matrix_state import matrix_event_key
import native_sync_state_smoke as fixture


class HistoryTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        await fixture.NativeSyncTests.asyncSetUp(self)
        self.room = "!room:test"
        self.client.get_joined_rooms = AsyncMock(return_value=[self.room])
        self.gap = {"from_token": "history", "until": "$anchor", "before": "new-input"}
        self.matrix.snapshot["state"]["rooms"][self.room] = {"gaps": ["history"],
            "backfill": {"history": self.gap}, "through": "$latest"}
        self.matrix.backfill = Mock(side_effect=lambda snapshot, page: snapshot)

    def message(self, event_id, **kwargs):
        return {**fixture.event(event_id, **kwargs), "room_id": self.room}

    def page(self, events, *, start="history", end="older"):
        self.client.api.request = AsyncMock(return_value={"start": start, "end": end, "chunk": events})

    async def test_native_reverse_page_prepares_without_running_or_rebuffering(self):
        anchor = self.message("$anchor")
        self.matrix.inputs[matrix_event_key(self.room, "$anchor")] = {"room_id": self.room, "event_id": "$anchor",
            "intent": "message", "input": {"sender": "@human:test", "type": "m.room.message",
                "content": anchor["content"]}, "native_commit": {"runtime": "hermes"}}
        self.page([self.message("$latest"), self.message("$filtered", sender="@worker:test"),
            self.message("$context", mention=False), anchor, self.message("$already-covered")])
        self.adapter._processed_events.append("$latest")
        self.adapter._processed_events_set.add("$latest")
        assert await recover_history(self.shared) == {}
        params = self.client.api.request.await_args.kwargs["query_params"]
        assert params["dir"] == "b" and params["from"] == "history" and int(params["limit"]) == 10
        assert json.loads(params["filter"])["not_types"] == ["com.agentteams.session_receipt"]
        page = self.matrix.backfill.call_args.args[1]
        assert [i["event_id"] for i in page["inputs"]] == ["$latest", "$context", "$anchor"]
        assert [i["intent"] for i in page["inputs"]] == ["message", "context", "message"]
        assert "native_commit" not in page["inputs"][-1]
        assert page["from_token"] == "history" and page["next_token"] == "older"
        assert page["scanned"] == 5
        assert self.admitted == []
        assert self.adapter._history.event_ids(self.room) == []
        assert self.adapter._processed_events_set == {"$latest"}

    async def test_backfill_respects_remaining_budget_and_skips_receipt_lookups(self):
        self.gap["scanned"] = 47
        receipt = {**self.message("$receipt"), "type": "com.agentteams.session_receipt"}
        progress = self.message("$progress")
        progress["content"]["org.agentteams.progress_only"] = True
        self.page([receipt, progress, self.message("$new")])
        self.matrix.input = Mock(wraps=self.matrix.input)
        assert await recover_history(self.shared) == {}
        assert int(self.client.api.request.await_args.kwargs["query_params"]["limit"]) == 3
        self.matrix.input.assert_called_once_with(matrix_event_key(self.room, "$new"))
        assert self.matrix.backfill.call_args.args[1]["scanned"] == 3

    async def test_compacted_anchor_keeps_coverage_without_enqueuing_old_message(self):
        anchor = self.message("$anchor")
        self.matrix.inputs[matrix_event_key(self.room, "$anchor")] = {
            "room_id": self.room, "event_id": "$anchor", "intent": "message",
            "input": {"sender": anchor["sender"], "type": anchor["type"],
                      "origin_server_ts": anchor["origin_server_ts"], "content": None},
            "retired_content_sha256": "fixture-digest", "execution": {"state": "completed"},
        }
        self.page([self.message("$latest"), anchor, self.message("$already-covered")])
        assert await recover_history(self.shared) == {}
        page = self.matrix.backfill.call_args.args[1]
        assert [i["event_id"] for i in page["inputs"]] == ["$latest", "$anchor"]
        assert page["inputs"][-1]["input"]["content"]["body"] == anchor["content"]["body"]
        assert self.admitted == []
        assert self.matrix.inputs[matrix_event_key(self.room, "$anchor")]["input"]["content"] is None

    async def test_actual_decoder_identity_and_errors_guard_entire_page(self):
        raw = self.message("$encrypted")
        encrypted = {**raw, "type": "m.room.encrypted", "content": {"algorithm": "m.megolm.v1.aes-sha2",
            "ciphertext": "fixture", "sender_key": "k", "device_id": "device", "session_id": "session"}}
        self.page([self.message("$sibling"), encrypted])
        decrypt = AsyncMock(side_effect=RuntimeError("missing key"))
        self.client.crypto = SimpleNamespace(decrypt_megolm_event=decrypt)
        failures = await recover_history(self.shared)
        assert self.room in failures and not self.admitted
        self.matrix.backfill.assert_not_called()
        decrypt.side_effect = None
        decrypt.return_value = Event.deserialize({**copy.deepcopy(raw), "room_id": "!foreign:test"})
        assert isinstance((await recover_history(self.shared))[self.room], RecoveryConflict)
        self.matrix.backfill.assert_not_called()
        decrypt.return_value = Event.deserialize(copy.deepcopy(raw))
        assert await recover_history(self.shared) == {}
        saved = self.matrix.backfill.call_args.args[1]["inputs"][-1]
        assert saved["input"]["content"]["body"] == raw["content"]["body"] and not self.admitted

    async def test_native_history_membership_and_page_start_must_match(self):
        self.page([self.message("$new")], start="unrelated")
        self.client.get_joined_rooms.return_value = ["!other:test"]
        assert self.room in await recover_history(self.shared)
        self.client.api.request.assert_not_awaited()
        self.client.get_joined_rooms.return_value = [self.room]
        assert self.room in await recover_history(self.shared)
        self.matrix.backfill.assert_not_called()
        self.page([{**self.message("$new"), "room_id": "!other:test"}])
        assert self.room in await recover_history(self.shared)
        self.matrix.backfill.assert_not_called()

    async def test_initial_sync_commits_gap_without_waiting_for_history_and_disconnect_cancels_it(self):
        polling_history = asyncio.Event()
        cancelled = asyncio.Event()

        async def slow_page(*args, **kwargs):
            polling_history.set()
            try:
                await asyncio.Future()
            finally:
                cancelled.set()

        # Go retains full pagination bounds when the same gap is ingested
        # again. The in-memory fixture otherwise replaces the room wholesale.
        ingest = self.matrix.ingest
        def retain_gap(snapshot, consumer, inputs, rooms=None):
            if rooms and self.room in rooms and rooms[self.room].get("gaps"):
                rooms[self.room]["backfill"] = {"history": self.gap}
            return ingest(snapshot, consumer, inputs, rooms)
        self.matrix.ingest = retain_gap
        self.client.api.request = AsyncMock(side_effect=slow_page)
        self.native_http.return_value = fixture.response(fixture.event("$retained"), limited=True)
        first = await self.client.sync(timeout=10000, full_state=True)
        await asyncio.wait_for(self.adapter._absorb_sync(self.client, first, initial=True), timeout=1)
        assert await self.client.sync_store.get_next_batch() == "next"
        assert self.matrix.snapshot["state"]["rooms"][self.room]["gaps"]
        assert self.admitted == [] and not polling_history.is_set()

        self.native_http.return_value = {"next_batch": "idle"}
        self.adapter._sync_task = asyncio.create_task(self.adapter._sync_loop())
        await asyncio.wait_for(polling_history.wait(), timeout=1)
        assert self.native_http.call_args.kwargs["timeout"] == 0
        assert self.native_http.call_args.kwargs["since"] == "next"
        await self.adapter.disconnect()
        assert cancelled.is_set() and self.adapter._sync_task.done()
        self.matrix.backfill.assert_not_called()
        assert not self.admitted

    async def test_managed_ready_waits_for_successful_full_recovery_scan(self):
        self.adapter._pending_matrix_ready = False
        self.adapter._pending_matrix = SimpleNamespace(drain=AsyncMock())
        self.adapter._recover_tasks = AsyncMock(side_effect=[RuntimeError("storage offline"), None, None])
        self.page([], end=None)
        self.native_http.return_value = {"next_batch": "base"}
        first = await self.client.sync(timeout=10000, full_state=True)
        await self.adapter._absorb_sync(self.client, first, initial=True)
        self.adapter._recover_tasks.assert_not_awaited()
        with patch("worker_handoff.recovery_scanned") as scanned, patch.object(
            self.adapter, "_report_connected", new_callable=AsyncMock
        ) as report:
            with self.assertRaisesRegex(RuntimeError, "storage offline"):
                await fixture.NativeSyncTests.absorb(self, {"next_batch": "tick"})
            assert not self.adapter._pending_matrix_ready
            scanned.assert_not_called()
            report.assert_not_awaited()
            await fixture.NativeSyncTests.absorb(self, {"next_batch": "retry"})
            assert self.adapter._pending_matrix_ready
            scanned.assert_called_once()
            report.assert_awaited_once()
            await fixture.NativeSyncTests.absorb(self, {"next_batch": "later"})
            assert self.adapter._recover_tasks.await_count == 3
            scanned.assert_called_once()
            report.assert_awaited_once()

    async def test_absorb_drives_preexisting_history_without_new_room_messages(self):
        self.page([self.message("$offline")], end=None)
        await fixture.NativeSyncTests.absorb(self, {"next_batch": "tick"})
        self.matrix.backfill.assert_called_once()
        page = self.matrix.backfill.call_args.args[1]
        assert page["inputs"][0]["event_id"] == "$offline" and page["next_token"] == ""
        assert self.admitted == []


if __name__ == "__main__":
    unittest.main()
