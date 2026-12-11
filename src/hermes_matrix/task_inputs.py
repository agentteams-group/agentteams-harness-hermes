"""Translate Core-admitted Task inputs to Hermes' ticketed native steer queue."""
import os
from pathlib import Path

import yaml

from runtime_control import task_supplement, admit_native_supplement, retire_native_supplement
from task_recovery import Recovery
from worker_matrix_state import matrix_event_key


def supplement_text(event_id, body):
    return (f"[Message {event_id}]\nThis is a supplement to the current request. "
            "Keep earlier requirements unless the user explicitly changes them and preserve completed work. "
            "Address the original request and all applicable supplements in one final response.\n\n"
            + body)


async def steer(adapter, entry):
    run = adapter._task_runs.get(entry['room_id'])
    if not run:
        return None
    event = run['event']
    identity = getattr(event, '_agentteams_recovery', None)
    source = entry['input']
    content = source['content']
    runtime = yaml.safe_load(Path(os.environ['TEAMHARNESS_RUNTIME_CONFIG']).read_text())
    if not task_supplement(runtime, {**identity, 'room_id': event.source.chat_id}, {
            'room_id': entry['room_id'], 'event_id': entry['event_id'], 'sender': source['sender'],
            'body': content.get('body'), 'mentions': (content.get('m.mentions') or {}).get('user_ids', []),
            'answer': content.get('com.agentteams.answer'), 'execution_control': content.get('com.agentteams.control')}):
        return None
    runner = getattr(adapter._message_handler, '__self__', None)
    agent = runner._running_agents.get(run['session_key']) if runner else None
    turn = getattr(event, '_agentteams_task_turn', None)
    if agent is None or turn is None:
        return False  # Native startup/finish boundary: leave the durable input pending.
    key = matrix_event_key(entry['room_id'], entry['event_id'])
    if key in turn.supplements:
        return True
    import asyncio
    from worker_matrix_state import WorkerMatrix
    if not await asyncio.to_thread(admit_native_supplement, WorkerMatrix('hermes'), key):
        return True
    text = supplement_text(entry['event_id'], content['body'])
    if not agent.steer(text, ticket=key):
        return False
    turn.supplements[key] = {'entry': entry, 'text': text, 'agent': agent}
    return True


def _has_supplement(messages, text):
    return any(row.get("role") == "user" and row.get("display_kind") == "steer"
               and text in (row.get("api_content") or str(row.get("content", "")))
               for row in messages)


def commit(turn, agent, messages, conversation_history):
    candidates = {key: item for key, item in list(turn.supplements.items())
                  if item.get("group_receipts") is None
                  and _has_supplement(messages, item["text"])}
    if not candidates:
        return
    agent._ensure_db_session()
    agent._persist_session(messages, conversation_history)
    _acknowledge(turn, agent, {key: item for key, item in candidates.items() if key in turn.supplements})


def confirm_persisted_inputs(turn, agent):
    candidates = {key: item for key, item in list(turn.supplements.items())
                  if item["agent"] is agent}
    if candidates:
        rows = agent._session_db.get_messages(agent.session_id, include_ancestors=True)
        _acknowledge(turn, agent, {key: item for key, item in candidates.items()
                                  if _has_supplement(rows, item["text"])}, rows=rows)


def _acknowledge(turn, agent, candidates, *, rows=None):
    if not candidates:
        return
    from worker_matrix_state import WorkerMatrix
    matrix = WorkerMatrix('hermes')
    if rows is None:
        rows = agent._session_db.get_messages(agent.session_id, include_ancestors=True)
    digest = Recovery.digest({'session_id': agent.session_id, 'messages': rows})
    for key, item in candidates.items():
        if not _has_supplement(rows, item["text"]):
            raise RuntimeError('Hermes has not persisted the supplementary input')
        snapshot = matrix.native_input(key)
        if not matrix.native_current(snapshot, agent.session_id, digest):
            matrix.native_committed(key, snapshot, agent.session_id, digest)
        progress = getattr(turn, "progress", None)
        if progress:
            if "control" in item:
                source = item["control"]
                source_id, body = source["event_id"], source["body"]
            elif "entry" in item:
                source = item["entry"]
                source_id, body = source["event_id"], source["input"]["content"]["body"]
            else:
                source_id, body = item["event_id"], item["body"]
            progress.continue_after(source_id, body)
        if item.get("group_receipts") is not None:
            item["group_receipts"].put(item["control"])
        elif item.get("direct_receipts") is not None:
            item["direct_receipts"].enqueue(item["room"], item["event_id"])
        else:
            retire_native_supplement(matrix, key)
        agent.withdraw_steer(key)
        turn.supplements.pop(key)


def close(event):
    turn = getattr(event, '_agentteams_task_turn', None)
    for key, item in list(getattr(turn, 'supplements', {}).items()):
        item['agent'].withdraw_steer(key)
    # Unconsumed inputs stay in Core's pending queue for the next ordinary turn.
