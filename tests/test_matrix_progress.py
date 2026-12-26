import asyncio
import importlib.util
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from hermes_matrix.progress import MatrixProgress

def test_delegate_progress_shows_the_declared_child_goals():
    if importlib.util.find_spec('agent') is None:
        import pytest
        pytest.skip('Requires the installed Hermes SDK')

    async def check():
        send = AsyncMock(return_value='$tool')
        display = MatrixProgress(send, SimpleNamespace(message_id='$source', source=SimpleNamespace(chat_id='!task')))
        await display.tool('child', 'delegate_task', {'tasks': [{'goal': '扫描目录'}, {'goal': '检查测试\n附加说明'}]})
        block = send.await_args.args[1]['org.agentteams.run']['blocks'][0]
        assert [child['task'] for child in block['subagents']] == ['扫描目录', '检查测试']
        assert [child['name'] for child in block['subagents']] == ['Hermes-1', 'Hermes-2']
        assert block['subagents'][0]['status'] == 'running'
        assert block['subagent_action'] == 'spawn_agent'
        assert block['subagent_target'] == '扫描目录、检查测试'
        await display.tool('child', 'delegate_task', {}, '{"results":[{"task_index":1,"status":"failed"},{"task_index":0,"status":"completed"}]}', finished=True)
        final = send.await_args.args[1]['m.new_content']['org.agentteams.run']['blocks'][0]
        assert [row['status'] for row in final['subagents']] == ['completed', 'failed']
        await display.tool('bg', 'delegate_task', {'goal':'扫描', 'profile':'Scout'}, '{"status":"dispatched"}', finished=True)
        child = send.await_args.args[1]['org.agentteams.run']['blocks'][0]['subagents'][0]
        assert (child['name'], child['status']) == ('Scout', 'running')
        await display.tool('list', 'delegate_task', {'action':'list'})
        assert 'subagents' not in send.await_args.args[1]['org.agentteams.run']['blocks'][0]
    asyncio.run(check())


def test_accepted_supplement_keeps_an_in_flight_tool_in_the_original_segment():
    async def check():
        sent = []
        async def send(room, content):
            sent.append(content)
            return '$' + str(len(sent))
        event = SimpleNamespace(message_id='$original', text='列出文件', source=SimpleNamespace(chat_id='!task'))
        display = MatrixProgress(send, event)
        running = {'type': 'tool_call', 'tool_call_id': 'first', 'status': 'running'}
        await display.publish('tool:first', running)
        # Set the native boundary and publish a delayed edit for the old tool.
        with patch('runtime_feedback.generate_feedback', new=AsyncMock(return_value='好，我会改为查看当前路径。')):
            display.continue_after('$supplement', '只看当前路径')
            await asyncio.sleep(0)
            await asyncio.sleep(0)
        await display.publish('tool:first', {**running, 'status': 'succeeded'}, segment=display.supplement_id)
        await display.publish('tool:next', {**running, 'tool_call_id': 'next'}, segment=display.supplement_id)
        feedback = next(row for row in sent if row['org.agentteams.run'].get('supplement_ack'))
        assert feedback['body'] == '好，我会改为查看当前路径。'
        assert 'supplement_event_id' not in sent[-2]['m.new_content']['org.agentteams.run']
        assert sent[-1]['org.agentteams.run']['supplement_event_id'] == '$supplement'
    asyncio.run(check())


def test_native_failure_survives_gateway_error_handling():
    async def check():
        sent = []
        async def send(room, content):
            sent.append(content)
            return '$failed'
        display = MatrixProgress(send, SimpleNamespace(message_id='$source', source=SimpleNamespace(chat_id='!task')))
        display.failed = True
        await display.finish()
        assert sent[0]['org.agentteams.run']['blocks'][0]['kind'] == 'failed'
    asyncio.run(check())


def test_end_differentiates_reply_silence_stop_and_failure():
    async def check():
        for replied, cancelled, failed, expected in [
            (True, False, False, 'completed'), (False, False, False, 'quiet'),
            (True, True, False, 'cancelled'), (True, False, True, 'failed'),
        ]:
            send = AsyncMock(return_value='$end')
            display = MatrixProgress(send, SimpleNamespace(message_id='$source', source=SimpleNamespace(chat_id='!task')))
            display.replied = replied
            await display.finish(failed=failed, cancelled=cancelled)
            content = send.call_args.args[1]
            assert content['org.agentteams.progress_only'] is True
            block, = content['org.agentteams.run']['blocks']
            assert block['type'] == 'end' and block['kind'] == expected and block['title']
    asyncio.run(check())


def test_ordinary_worker_delivered_reply_closes_its_own_run():
    if importlib.util.find_spec('agent') is None:
        import pytest
        pytest.skip('Requires the installed Hermes SDK')
    from hermes_matrix.overlay_adapter import MatrixAdapter
    from hermes_matrix.progress import current_progress
    from unittest.mock import Mock

    async def check():
        adapter = MatrixAdapter.__new__(MatrixAdapter)
        adapter._pending_matrix = SimpleNamespace(deliver=AsyncMock(return_value='$reply'))
        ordinary = SimpleNamespace(matrix=Mock(), group_stopping=False, identity={'event_key': 'key'})
        event = SimpleNamespace(message_id='$prompt', source=SimpleNamespace(chat_id='!team'),
                                _agentteams_message=ordinary)
        send = AsyncMock(return_value='$end')
        display = MatrixProgress(send, event)
        token = current_progress.set(display)
        try:
            await adapter._send_final_text(event, 'session', '大家好', {}, False, 0, Mock())
            await display.finish()
        finally:
            current_progress.reset(token)
        send.assert_awaited_once()
        run = send.call_args.args[1]['org.agentteams.run']
        assert run['run_id'] == display.run_id
        assert run['blocks'] == [{'type': 'end', 'kind': 'completed', 'title': '已完成'}]
    asyncio.run(check())


def test_parallel_same_name_calls_keep_exact_ids_results_and_one_run():
    if importlib.util.find_spec('agent') is None:
        import pytest
        pytest.skip('Requires the installed Hermes SDK; also run by native_public_tasks_smoke')
    async def check():
        sent = []
        async def send(room, content):
            assert room == '!task'
            sent.append(content)
            return '$' + str(len(sent))
        event = SimpleNamespace(message_id='$source', source=SimpleNamespace(chat_id='!task'))
        display = MatrixProgress(send, event)
        display.reasoning('独立检查页面。')
        display.tool_started('one', 'read_file', {'path': 'index.html', 'api_key': 'private'})
        display.tool_started('two', 'read_file', {'path': 'missing.html'})
        display.tool_completed('two', 'read_file', {'path': 'missing.html'}, '{"error":"not found"}')
        display.tool_completed('one', 'read_file', {'path': 'index.html', 'api_key': 'private'}, '{"content":"<html>ok</html>"}')
        await display.finish()
        blocks = [(row.get('m.new_content') or row)['org.agentteams.run']['blocks'][0] for row in sent]
        assert len(blocks) == 6
        assert blocks[0] == {'type': 'thinking', 'content': '独立检查页面。'}
        assert [block['tool_call_id'] for block in blocks[1:5]] == ['one', 'two', 'two', 'one']
        assert blocks[3]['status'] == 'failed' and blocks[4]['status'] == 'succeeded'
        assert blocks[4]['arguments']['api_key'] == '[REDACTED]'
        assert blocks[4]['result'] == '{"content":"<html>ok</html>"}'
        assert sent[3]['m.relates_to']['event_id'] == '$3'
        assert sent[4]['m.relates_to']['event_id'] == '$2'
        assert blocks[5]['kind'] == 'quiet'
        assert all((row.get('m.new_content') or row)['org.agentteams.progress_only'] for row in sent)
        assert len({(row.get('m.new_content') or row)['org.agentteams.run']['run_id'] for row in sent}) == 1
    asyncio.run(check())


def test_successful_task_phase_closes_progress_and_keeps_its_run_on_recovery():
    async def check():
        sent = []
        async def send(room, content):
            sent.append(content)
        identity = {"team_id": "squad", "task_id": "stage", "generation": 1}
        run_ids = []
        for source in ("$assignment", "recovery:squad/stage:1"):
            event = SimpleNamespace(message_id=source, source=SimpleNamespace(chat_id="!task"),
                                    _agentteams_recovery=identity)
            display = MatrixProgress(send, event)
            run_ids.append(display.run_id)
            await display.finish()
        assert run_ids[0] == run_ids[1]
        assert len(sent) == 2
        assert all(row['org.agentteams.run']['blocks'][0]['kind'] == 'quiet' for row in sent)
        assert all(row['org.agentteams.progress_only'] for row in sent)
    asyncio.run(check())


def test_partial_progress_is_visible_before_tool_use_and_finalizes_in_place():
    async def check():
        sent = []
        ready = asyncio.Event()

        async def send(room, content):
            sent.append(content)
            ready.set()
            return '$' + str(len(sent))

        display = MatrixProgress(send, SimpleNamespace(message_id='$source', source=SimpleNamespace(chat_id='!task')))
        display.reasoning('first')
        await asyncio.wait_for(ready.wait(), 1)
        display.reasoning(' second')
        await display.finish()
        assert len(sent) == 3
        assert sent[0]['org.agentteams.run']['blocks'][0]['isStreaming']
        assert sent[1]['m.relates_to'] == {'rel_type': 'm.replace', 'event_id': '$1'}
        assert sent[1]['m.new_content']['org.agentteams.run']['blocks'][0]['content'] == 'first second'
    asyncio.run(check())


def test_automatic_compaction_uses_existing_run_and_hides_summary():
    from hermes_matrix.progress import current_progress, with_context_progress

    async def check():
        sent = []
        async def send(room, content):
            sent.append(content)
            return '$progress'
        event = SimpleNamespace(message_id='$original', text='task', source=SimpleNamespace(chat_id='!room'))
        display = MatrixProgress(send, event)
        token = current_progress.set(display)
        try:
            @with_context_progress
            def compact(agent):
                agent.context_compressor.compression_count += 1
                return "private"
            agent = SimpleNamespace(context_compressor=SimpleNamespace(compression_count=0))
            assert await asyncio.to_thread(compact, agent) == "private"
            await display.finish()
        finally:
            current_progress.reset(token)
        first, last = [msg.get("m.new_content", msg)["org.agentteams.run"] for msg in sent[:2]]
        assert first["run_id"] == last["run_id"] == display.run_id
        start, end = first["blocks"][0], last["blocks"][0]
        assert start["tool_name"] == "context_compaction"
        assert start["tool_call_id"] == end["tool_call_id"]
        assert [start["status"], end["status"]] == ["running", "succeeded"]
        assert "private" not in str(sent)
    asyncio.run(check())


def test_write_target_persists_without_resending_arguments(monkeypatch):
    monkeypatch.delenv("TERMINAL_CWD", raising=False)

    async def check():
        send = AsyncMock(return_value='$tool')
        display = MatrixProgress(send, SimpleNamespace(message_id='$source', source=SimpleNamespace(chat_id='!task')))
        block = dict(type='tool_call', tool_name='write_file', arguments={'content': 'example'})
        await display.publish('tool:x', dict(block, status='running'), target='src/report')
        await display.publish('tool:x', dict(block, status='succeeded'))
        edit = send.await_args.args[1]
        assert 'org.agentteams.run' not in edit
        final = edit['m.new_content']['org.agentteams.run']['blocks'][0]
        assert final['file_activity'] == final['arguments'] == {'path': 'src/report'}

    asyncio.run(check())


def test_shell_capture_precedes_matrix_queue(tmp_path):
    async def check():
        send = AsyncMock(return_value='$start')
        display = MatrixProgress(send, SimpleNamespace(message_id='$source', source=SimpleNamespace(chat_id='!task')))
        display.task_output = tmp_path
        with patch.dict('sys.modules', {'agent.display': SimpleNamespace(_detect_tool_failure=lambda *_: (False, None))}):
            display.tool_started('cmd', 'terminal', {})
            (tmp_path / 'actual').touch()
            display.tool_completed('cmd', 'terminal', {}, '{}')
            (tmp_path / 'later').touch()
            await display.finish()
        block = send.await_args_list[1].args[1]['m.new_content']['org.agentteams.run']['blocks'][0]
        assert block['file_activity']['path'] == 'actual'
        assert 'additional_files' not in block
    asyncio.run(check())
