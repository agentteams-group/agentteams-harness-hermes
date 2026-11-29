"""Native connect may synchronously dispatch Matrix input during first sync."""
import asyncio
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import AsyncMock, Mock

from test_overlay_image_downgrade import _load_overlay_with_fake_gateway


def test_recovery_claim_precedes_connect_without_blocking_initial_sync(monkeypatch):
    module, native = _load_overlay_with_fake_gateway(monkeypatch)
    monkeypatch.delenv("AGENTTEAMS_CONTROLLER_URL", raising=False)
    order = []

    async def check():
        adapter = module.MatrixAdapter.__new__(module.MatrixAdapter)
        adapter._client = object()
        adapter._wrap_send_message_event = Mock()
        # Exercise the prior gate's real startup ordering as well: waiting for
        # this gate inside initial sync deadlocks before connect can finish.
        adapter._recovery_admission = asyncio.Event()
        adapter._recovery_admission.set()
        async def recover(*args, **kwargs):
            order.append("claim-only" if kwargs.get("claim_only") else "resume")
        async def on_message(self, event):
            order.append("native-sync")
        async def connect(self, **kwargs):
            await self._on_room_message(SimpleNamespace(content={}))
            return True
        adapter._recover_tasks = recover
        monkeypatch.setattr(native, "_on_room_message", on_message, raising=False)
        monkeypatch.setattr(native, "connect", connect, raising=False)
        assert await asyncio.wait_for(adapter.connect(), timeout=1)
        assert await asyncio.wait_for(adapter.connect(is_reconnect=True), timeout=1)
    asyncio.run(check())
    assert order == ["claim-only", "native-sync", "resume"] * 2

def test_retired_runs_send_only_after_matrix_client_exists(monkeypatch):
    module, _ = _load_overlay_with_fake_gateway(monkeypatch)
    monkeypatch.setattr(sys.modules["gateway.platforms.event"], "MessageEvent", object, raising=False)
    matrix_types = ModuleType("mautrix.types")
    matrix_types.EventType = SimpleNamespace(ROOM_MESSAGE="m.room.message")
    monkeypatch.setitem(sys.modules, "mautrix.types", matrix_types)
    entry = {"team_id": "qa", "task": {"task_id": "task-1"}}
    task = {"task_id": "task-1", "execution": {"state": "needs_verification", "generation": 2}}
    recovery = Mock(process="replacement")
    recovery.discover.return_value = {"tasks": [entry]}
    recovery.claim.return_value = {"task": task}
    notice = {"room_id": "!task:test", "content": {"body": "closed"}, "transaction": "retired"}
    retired = Mock(return_value=[notice])
    acknowledge = Mock()
    monkeypatch.setattr("task_recovery.Recovery", Mock(return_value=recovery))
    monkeypatch.setattr("worker_matrix_state.WorkerMatrix", Mock())
    monkeypatch.setattr("worker_sessions.WorkerSessions", Mock())
    monkeypatch.setattr("runtime_control.retired_task_runs", retired)
    monkeypatch.setattr("runtime_control.retired_run_delivered", acknowledge)

    async def check():
        adapter = module.MatrixAdapter.__new__(module.MatrixAdapter)
        adapter._client = None
        await adapter._recover_tasks_serial(None, only_team=None, claim_only=True, source_event=None)
        recovery.claim.assert_called_once()
        retired.assert_not_called()
        send = AsyncMock(return_value="$retired:test")
        adapter._client = SimpleNamespace(send_message_event=send)
        await adapter._recover_tasks_serial(None, only_team=None, claim_only=False, source_event=None)
        send.assert_awaited_once()
        assert send.call_args.kwargs["txn_id"] == "retired"
        acknowledge.assert_called_once_with("replacement", "retired", "$retired:test")

    asyncio.run(check())
