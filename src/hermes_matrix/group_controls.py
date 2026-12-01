"""Attach Matrix group controls to Hermes' running native agent."""

import asyncio
from importlib.util import find_spec
from queue import SimpleQueue

from agent.interrupt_compat import request_hard_interrupt


async def run_group(adapter, event, session_key, run_native):
    turn = getattr(event, "_agentteams_task_turn", None)
    if turn is None or turn.progress is None or not find_spec("group_matrix"):
        return await run_native(event, session_key)
    from group_matrix import GroupRun
    room = event.source.chat_id
    group = await asyncio.to_thread(GroupRun.start, "hermes", room, event.source.user_id, turn.progress.run_id)
    if not group:
        return await run_native(event, session_key)

    receipts = SimpleQueue()
    pending = []
    done = asyncio.Event()
    ordinary = event._agentteams_message
    stop = None
    status = "failed"
    runner = getattr(adapter._message_handler, "__self__", None)

    async def flush_receipts():
        while not receipts.empty():
            await asyncio.to_thread(group.settle, receipts.get_nowait(), "accepted")

    async def watch():
        nonlocal stop
        while not done.is_set():
            await flush_receipts()
            pending.extend(await asyncio.to_thread(group.poll))
            while pending:
                control = pending[0]
                agent = runner._running_agents.get(session_key) if runner else None
                if stop or done.is_set():
                    await asyncio.to_thread(group.settle, pending.pop(0), "rejected", "run_ending")
                elif agent is None:
                    break
                elif control["action"] == "stop":
                    if not request_hard_interrupt(agent):
                        break
                    ordinary.group_stopping = True
                    stop = pending.pop(0)
                else:
                    key = control["key"]
                    text = f"[Message {control['event_id']}]\n{control['body']}"
                    turn.supplements[key] = {"text": text, "agent": agent, "control": control,
                                             "group_receipts": receipts}
                    if not agent.steer(text, ticket=key):
                        turn.supplements.pop(key, None)
                        break
                    pending.pop(0)
            try:
                await asyncio.wait_for(done.wait(), 0.5)
            except TimeoutError:
                pass

    watcher = asyncio.create_task(watch())
    try:
        result = await run_native(event, session_key)
        status = "completed"
        return result
    finally:
        done.set()
        try:
            await watcher
            await flush_receipts()
            for key, item in list(turn.supplements.items()):
                if item.get("group_receipts") is receipts:
                    item["agent"].withdraw_steer(key)
                    turn.supplements.pop(key, None)
                    await asyncio.to_thread(group.settle, item["control"], "rejected", "run_ended")
            for control in pending:
                await asyncio.to_thread(group.settle, control, "rejected", "run_ended")
            if stop:
                await asyncio.to_thread(ordinary.matrix.message_cancel, ordinary.identity)
                await asyncio.to_thread(group.settle, stop, "stopped")
                status = "stopped"
        finally:
            await asyncio.to_thread(group.close, status)
