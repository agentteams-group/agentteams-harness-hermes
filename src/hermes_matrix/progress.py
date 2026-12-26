"""Publish native lifecycle callbacks as ID-correlated Matrix run blocks."""
import asyncio
from contextvars import ContextVar
from functools import wraps
import json
import logging
import os
import threading
import time

from run_progress import progress_text, progress_value as bounded

try:
    from run_file_activity import FileActivity
except ImportError:  # Older Core build contexts
    FileActivity = None

current_progress = ContextVar('agentteams_matrix_progress', default=None)
logger = logging.getLogger(__name__)


def with_context_progress(compress):
    """Correlate both edges with this turn. Do not publish the summary."""
    @wraps(compress)
    def wrapped(agent, *args, **kwargs):
        display = current_progress.get()
        if not display:
            return compress(agent, *args, **kwargs)
        identity = f"context-{time.monotonic_ns()}"
        block = dict(type="tool_call", tool_name="context_compaction",
                     tool_call_id=identity, arguments={}, status="running")
        display.submit(display.publish(identity, block, segment=display.supplement_id))
        compressor = getattr(agent, "context_compressor", None)
        count = getattr(compressor, "compression_count", 0)
        status = "failed"
        try:
            result = compress(agent, *args, **kwargs)
            if getattr(compressor, "compression_count", 0) > count:
                status = "succeeded"
            return result
        finally:
            display.submit(display.publish(identity, dict(block, status=status,
                                                          finished_at=int(time.time() * 1000))))
    return wrapped


def task_run_id(team, task, generation):
    from runtime_control import task_run_id as common_run_id
    return common_run_id(team, task, generation)


class MatrixProgress:
    def __init__(self, send, event):
        self.send, self.room = send, event.source.chat_id
        identity = getattr(event, '_agentteams_recovery', None) or {}
        self.run_id = (task_run_id(identity["team_id"], identity["task_id"], identity["generation"])
                       if identity else f"hermes:{event.message_id}:0")
        self.loop = asyncio.get_running_loop()
        self.lock, self.reasoning_lock = asyncio.Lock(), threading.Lock()
        self.pending, self.calls, self.reasoning_text = [], {}, ''
        self.files = FileActivity() if FileActivity else None
        self.children = {}
        self.child_count = 0
        self.reasoning_step, self.last_preview = 0, None
        self.failed = False
        self.replied = False
        self.request = getattr(event, 'text', '') or ''
        self.supplement_id = None
        self.supplements = set()

    def continue_after(self, event_id, text):
        if event_id in self.supplements:
            return
        self.supplements.add(event_id)
        self.supplement_id = event_id
        asyncio.run_coroutine_threadsafe(self.feedback(event_id, text), self.loop)

    async def feedback(self, event_id, text):
        from runtime_feedback import continuation_content, generate_feedback
        try:
            states = [item['status'] for item in list(self.calls.values())[-4:] if item.get('status')]
            answer = await generate_feedback(self.request, text, states)
            if answer:
                await self.send(self.room, continuation_content(self.run_id, event_id, answer))
        except (OSError, ValueError, RuntimeError):
            logger.warning("Matrix supplement feedback was unavailable")

    def submit(self, operation):
        self.pending.append(asyncio.run_coroutine_threadsafe(operation, self.loop))

    def reasoning(self, delta):
        from run_progress import progress_text
        with self.reasoning_lock:
            self.reasoning_text = (self.reasoning_text + delta)[:4096]
            now = time.monotonic()
            if self.last_preview is not None and now - self.last_preview < 2:
                return
            text = progress_text(self.reasoning_text)
            if text.strip():
                self.last_preview = now
                self.submit(self.preview(self.reasoning_step, text, self.supplement_id))

    async def preview(self, step, text, segment):
        if step == self.reasoning_step:
            await self.publish(f'reasoning:{step}', {'type': 'thinking', 'content': text, 'isStreaming': True},
                               segment=segment)

    def finish_reasoning(self):
        from run_progress import progress_text
        with self.reasoning_lock:
            text = progress_text(self.reasoning_text)
            self.reasoning_text, self.last_preview = '', None
            if text:
                self.submit(self.publish(f'reasoning:{self.reasoning_step}', {'type': 'thinking', 'content': text},
                                         segment=self.supplement_id))
                self.reasoning_step += 1

    def tool_started(self, identity, name, arguments):
        self.finish_reasoning()
        if name in ('terminal', 'write_file', 'patch') and hasattr(self.files, 'observe'):
            self.files.observe(dict(tool_call_id=identity, status='running', arguments=arguments),
                               getattr(self, 'task_output', None), command=name == 'terminal')
        self.submit(self.tool(identity, name, arguments, segment=self.supplement_id))

    def tool_completed(self, identity, name, arguments, result):
        paths = []
        watch = getattr(self.files, 'observer', None)
        if watch and identity in watch.active:
            # Capture now. A subsequent tool can start before the event loop drains.
            paths = watch.finish(identity, succeeded=True)
        self.submit(self.tool(identity, name, arguments, result, finished=True, paths=paths))

    async def tool(self, identity, name, arguments, result=None, *, finished=False, segment=None, paths=None):
        from agent.display import _detect_tool_failure
        block = {'type': 'tool_call', 'tool_name': name, 'tool_call_id': identity,
                 'arguments': bounded(arguments or {}), 'status': 'running'}
        if finished:
            failed, _ = _detect_tool_failure(name, result)
            block.update(status='failed' if failed else 'succeeded', result=bounded(result), finished_at=int(time.time() * 1000))
            if paths and not failed:
                from run_file_activity import attach
                attach(block, await asyncio.to_thread(self.files.snapshots, paths, self.task_output))
        if name == 'delegate_task' and (identity in self.children or (
                isinstance(arguments, dict) and str(arguments.get('action') or 'spawn').strip().lower() == 'spawn')):
            if identity not in self.children and isinstance(arguments, dict):
                tasks = arguments.get('tasks')
                tasks = tasks if isinstance(tasks, list) and tasks else [arguments]
                self.children[identity] = []
                for row in tasks:
                    if not isinstance(row, dict):
                        continue
                    self.child_count += 1
                    label = row.get('name') or row.get('agent_name') or row.get('profile') or row.get('role')
                    goal = row.get('goal')
                    self.children[identity].append({
                        'id': f'child-{self.child_count}',
                        'name': progress_text(label.strip())[:48] if isinstance(label, str) and label.strip() else f'Hermes-{self.child_count}',
                        'task': progress_text(goal.strip().split('\n', 1)[0])[:120] if isinstance(goal, str) else '',
                    })
            states = {}
            fallback = 'failed' if finished and failed else 'running'
            if finished:
                try:
                    report = json.loads(result) if isinstance(result, str) else result
                except ValueError:
                    report = None
                if isinstance(report, dict):
                    entries = report.get('results') or report.get('inline_results')
                    for item in entries if isinstance(entries, list) else []:
                        if isinstance(item, dict) and isinstance(item.get('task_index'), int):
                            state = item.get('status')
                            states[item['task_index']] = {
                                'completed': 'completed', 'interrupted': 'stopped', 'error': 'failed',
                                'failed': 'failed', 'timeout': 'failed',
                            }.get(state, fallback)
            children = [{**row, 'status': states.get(i, fallback)}
                        for i, row in enumerate(self.children.get(identity, []))]
            block.update(subagent_action='spawn_agent', subagents=children,
                         subagent_target='、'.join(child['task'][:80] for child in children[:4]))
        target = arguments.get('path') if name in {'write_file', 'patch'} and isinstance(arguments, dict) else None
        await self.publish('tool:' + identity, block, segment=segment, target=target)

    async def publish(self, key, block, *, segment=None, target=None):
        async with self.lock:
            previous = self.calls.get(key)
            if block['type'] == 'tool_call':
                block['started_at'] = previous['started_at'] if previous else int(time.time() * 1000)
            if target and not previous and self.files and block.get('status') == 'running':
                activity = await asyncio.to_thread(self.files.snapshot, target, getattr(self, 'task_output', None) or os.getenv('TERMINAL_CWD'))
                if activity:
                    block['file_activity'] = activity
            if previous and previous.get('file_activity'):
                block['file_activity'] = previous['file_activity']
                block['arguments'] = {'path': block['file_activity']['path']}
            content = {'msgtype': 'm.notice', 'body': block.get('tool_name') or '执行过程',
                       'org.agentteams.progress_only': True, 'm.mentions': {'user_ids': []},
                       'org.agentteams.run': {'version': '1', 'run_id': self.run_id, 'blocks': [block]}}
            segment = previous['segment'] if previous else segment
            if segment:
                content['org.agentteams.run']['supplement_event_id'] = segment
            if previous:
                content = {**content, 'm.new_content': content,
                           'm.relates_to': {'rel_type': 'm.replace', 'event_id': previous['event_id']}}
                if block.get("file_activity"):
                    content.pop("org.agentteams.run", None)
            event_id = await self.send(self.room, content)
            self.calls.setdefault(key, {'event_id': event_id, 'started_at': block.get('started_at'), 'segment': segment})
            if block.get('file_activity'):
                self.calls[key]['file_activity'] = block['file_activity']
            self.calls[key]['status'] = block.get('status')

    async def finish(self, *, failed=False, cancelled=False):
        failed = failed or self.failed
        self.finish_reasoning()
        for future in self.pending:
            await asyncio.wrap_future(future)
        if cancelled:
            kind, title = 'cancelled', '已停止'
        elif failed:
            kind, title = 'failed', '执行失败'
        elif self.replied:
            kind, title = 'completed', '已完成'
        else:
            kind, title = 'quiet', '已处理'
        await self.publish('ending', {'type': 'end', 'kind': kind, 'title': title}, segment=self.supplement_id)
