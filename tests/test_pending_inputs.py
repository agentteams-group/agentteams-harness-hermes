import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

from hermes_matrix.message_execution import PendingInputs


def test_fenced_input_does_not_block_the_next_message_in_the_room():
    matrix = Mock()
    matrix.load.return_value = {"state": {"pending": ["fenced", "next"]}}
    matrix.input.return_value = {
        "intent": "message",
        "room_id": "!room:test",
        "input": {"sender": "@person:test", "content": {}},
    }
    matrix.message.side_effect = [{"recovery": "verify"}, {"recovery": "resume"}]
    claimed = {"recovery": "resume"}
    matrix.message_claim.side_effect = [{"recovery": "verify"}, claimed]
    client = SimpleNamespace(get_joined_rooms=AsyncMock(return_value=["!room:test"]))
    inputs = PendingInputs(SimpleNamespace(_client=client), matrix)
    inputs.permitted = AsyncMock(return_value=True)
    inputs.resume = AsyncMock()

    asyncio.run(inputs.drain())

    assert matrix.message_claim.call_args_list == [call("fenced"), call("next")]
    inputs.resume.assert_awaited_once_with("next", claimed, None, [])


@pytest.mark.parametrize("action", ["stop", "steer"])
def test_retained_direct_control_only_reaches_its_original_run(monkeypatch, action):
    monkeypatch.setitem(sys.modules, "gateway.platforms.event", SimpleNamespace(MessageEvent=SimpleNamespace))

    async def run():
        room, sender, worker = "!room:test", "@person:test", "@worker:test"
        source = SimpleNamespace(chat_id=room, user_id=sender)
        active = {"event": SimpleNamespace(message_id="$original", source=source),
                  "task": Mock(done=lambda: False)}
        adapter = SimpleNamespace(_user_id=worker, _direct_runs={room: active},
            build_source=Mock(return_value=source), handle_message=AsyncMock())
        inputs = PendingInputs(adapter, Mock())
        inputs.permitted = AsyncMock(return_value=True)
        control = {"action": action, "run_id": "$stale", "agent_id": worker}
        entry = {"event_id": "$control", "room_id": room,
                 "input": {"sender": sender, "content": {"body": "明确控制", "com.agentteams.control": control}}}

        await inputs.resume_control("control-key", entry)
        adapter.handle_message.assert_not_awaited()
        control["run_id"] = "$original"
        await inputs.resume_control("control-key", entry)
        adapter.handle_message.assert_awaited_once()
        event = adapter.handle_message.await_args.args[0]
        assert event.message_id == "$control"
        assert event.raw_message["com.agentteams.control"] == control
        assert inputs.running == ({"control-key"} if action == "stop" else set())

    asyncio.run(run())
