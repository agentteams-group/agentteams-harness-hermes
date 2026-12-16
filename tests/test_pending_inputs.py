import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

import pytest

from hermes_matrix.message_execution import PendingInputs


def test_startup_restore_defers_pending_work_until_the_gateway_can_execute_it():
    runner = SimpleNamespace(_startup_restore_in_progress=True)
    matrix = Mock()
    matrix.load.return_value = {"state": {"pending": []}}
    inputs = PendingInputs(SimpleNamespace(_message_handler=SimpleNamespace(__self__=runner), _client=Mock()), matrix)

    async def check():
        await inputs.drain()
        matrix.load.assert_not_called()
        runner._startup_restore_in_progress = False
        await inputs.drain()
        matrix.load.assert_called_once_with()

    asyncio.run(check())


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
    inputs = PendingInputs(SimpleNamespace(_client=client, _task_runs={}), matrix)
    inputs.permitted = AsyncMock(return_value=True)
    inputs.resume = AsyncMock()

    asyncio.run(inputs.drain())

    assert matrix.message_claim.call_args_list == [call("fenced"), call("next")]
    inputs.resume.assert_awaited_once_with("next", claimed, None, [])


@pytest.mark.parametrize("withdrawn", [None, True, False])
def test_group_end_requeues_supplements_the_native_turn_did_not_consume(monkeypatch, withdrawn):
    from group_matrix import GroupRun
    from hermes_matrix.group_controls import run_group

    async def check():
        controls = [{"key": "B", "event_id": "$B", "action": "steer", "body": "follow up"}]
        group = Mock()
        polls = []

        def poll():
            polls.append(True)
            return controls if len(polls) == 1 else []

        group.poll.side_effect = poll
        monkeypatch.setattr(GroupRun, "start", Mock(return_value=group))
        agent = Mock()
        agent.steer.return_value = True
        agent.withdraw_steer.return_value = withdrawn
        running = Mock()
        running.get.return_value = agent if withdrawn is not None else None
        runner = SimpleNamespace(_running_agents=running)
        adapter = SimpleNamespace(_message_handler=SimpleNamespace(__self__=runner))
        turn = SimpleNamespace(progress=SimpleNamespace(run_id="A"), supplements={})
        event = SimpleNamespace(source=SimpleNamespace(chat_id="!room:test", user_id="@human:test"),
                                _agentteams_task_turn=turn)

        async def native(_event, _session):
            while not running.get.called:
                await asyncio.sleep(0)
            return "original result"

        assert await asyncio.wait_for(run_group(adapter, event, "session", native), 3) == "original result"
        group.settle.assert_called_once_with(controls[0], "rejected", "run_ended" if withdrawn is False else "run_ending")

    asyncio.run(check())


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


def test_busy_message_and_committed_notification_need_no_membership_or_recovery_lookup():
    matrix = Mock()
    matrix.load.return_value = {"state": {"pending": ["notice", "active"]}}
    matrix.input.side_effect = [
        {"intent": "task_notification", "native_commit": {"ref": "receipt"}, "room_id": "!r"},
        {"intent": "message", "room_id": "!r", "input": {"sender": "@u", "content": {}}},
    ]
    client = SimpleNamespace(get_joined_rooms=AsyncMock(return_value=["!r"]))
    inputs = PendingInputs(SimpleNamespace(_client=client), matrix)
    inputs.running.add("active")
    inputs.permitted = AsyncMock(return_value=True)
    asyncio.run(inputs.drain())
    client.get_joined_rooms.assert_not_awaited()
    matrix.message.assert_not_called()
    matrix.message_recovery_failed.assert_not_called()
