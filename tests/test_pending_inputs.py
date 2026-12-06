import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, call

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
