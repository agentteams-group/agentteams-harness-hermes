"""Manager completion comes from the installed SDK's acknowledged final send."""
import asyncio
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from agentteams_receipts import Receipts
from hermes_matrix.overlay_adapter import MatrixAdapter
from hermes_matrix.progress import MatrixProgress, current_progress


async def check():
    with TemporaryDirectory() as directory, patch.dict("os.environ", {"AGENTTEAMS_AGENT_ROLE": "manager"}):
        adapter = MatrixAdapter.__new__(MatrixAdapter)
        adapter._session_receipts = Receipts(Path(directory))
        event = SimpleNamespace(source=SimpleNamespace(chat_id="!dm:test"), message_id="$source")
        adapter._user_id = "@manager:test"
        sender, room = "@alice:test", event.source.chat_id
        from hermes_matrix.overlay_adapter import _NativeMatrixAdapter
        event.source.user_id = sender
        event.raw_message = {}
        event.text = "hello"
        adapter._direct_runs = {}
        adapter._execution_status = AsyncMock()
        with patch.object(adapter, "_direct_member", new=AsyncMock(return_value=True)), patch.object(
            _NativeMatrixAdapter, "_process_message_background", new=AsyncMock(side_effect=asyncio.CancelledError)
        ):
            try:
                await adapter._process_managed_message(event, "dm")
            except asyncio.CancelledError:
                pass
        assert adapter._session_receipts.pending_direct(adapter._user_id) == [(room, event.message_id, sender)]
        original = SimpleNamespace(room_id=room, sender=sender, event_id=event.message_id, type="m.room.message",
                                   timestamp=123, content={"msgtype":"m.text","body":"hello"})
        adapter._client = SimpleNamespace(get_event=AsyncMock(return_value=original),
            get_joined_members=AsyncMock(return_value={adapter._user_id:{},sender:{}}))
        adapter._dual_allow = Mock()
        adapter._direct_runs = {}
        with patch.object(adapter, "_on_matrix_input", new=AsyncMock()) as dispatch:
            await adapter._load_interrupted()
            await adapter._on_room_message(original)
            dispatch.assert_not_called()
            await adapter._resume_direct()
            await adapter._resume_direct()
            dispatch.assert_awaited_once()
            assert dispatch.call_args.args[0].event_id == event.message_id and original.timestamp == 123
        row = Mock()
        send = AsyncMock(return_value="$end")
        display = MatrixProgress(send, event)
        token = current_progress.set(display)
        with patch.object(adapter, "send_final_ledgered", new=AsyncMock(side_effect=[
            (SimpleNamespace(success=False, message_id=None), adapter),
            (SimpleNamespace(success=True, message_id="$final"), adapter),
        ])):
            await adapter._send_final_text(event, "key", "final", {}, False, 0, row)
            assert not display.replied
            unacked = Mock()
            adapter._session_receipts.flush(unacked)
            unacked.assert_not_called()
            await adapter._send_final_text(event, "key", "final", {}, False, 0, row)
        current_progress.reset(token)
        await display.finish()
        assert send.call_args.args[1]["org.agentteams.run"]["blocks"] == [
            {"type": "end", "kind": "completed", "title": "已完成"}]
        request = Mock(return_value={"event_id": "$receipt"})
        adapter._session_receipts.flush(request)
        assert request.call_args.args[2]["status"] == "completed"
        assert request.call_args.args[2]["m.relates_to"]["event_id"] == "$source"
        assert row.call_count == 2
        assert not adapter._session_receipts.pending_direct(adapter._user_id)


asyncio.run(check())
print("Hermes Manager writes completion only after the native final send succeeds")
