"""Attach Matrix group controls to Hermes' running native agent."""

import asyncio
from importlib.util import find_spec
from queue import SimpleQueue

from hermes_matrix.task_inputs import supplement_text

def report_task_stop(identity):
    from hermes_matrix.public_tasks import common
    task_id = identity["task_id"]
    result = common("task_cli").run({
        "action": "submit", "taskId": task_id, "team": identity["team_id"],
        "status": "BLOCKED", "summary": "An authorized operator stopped the current execution.",
    })
    return (common("task_receipt").task_receipt(result, task_id, "submit") is not None
            and result["task"].get("resultStatus") == "BLOCKED")


async def run_group(adapter, event, session_key, run_native):
    turn = getattr(event, "_agentteams_task_turn", None)
    if turn is None or turn.progress is None or not find_spec("group_matrix"):
        return await run_native(event, session_key)
    from group_matrix import GroupRun
    room = event.source.chat_id
    task = getattr(event, "_agentteams_recovery", None)
    group = None
    if not task:
        group = await asyncio.to_thread(GroupRun.start, "hermes", room, event.source.user_id, turn.progress.run_id, steer_media=True)
        if not group:
            return await run_native(event, session_key)

    receipts = SimpleQueue()
    pending = []
    done = asyncio.Event()
    ordinary = getattr(event, "_agentteams_message", None)
    stop = None
    status = "failed"
    runner = getattr(adapter._message_handler, "__self__", None)

    async def flush_receipts():
        while not receipts.empty():
            await asyncio.to_thread(group.settle, receipts.get_nowait(), "accepted")

    async def watch():
        nonlocal group, stop
        while not done.is_set():
            await flush_receipts()
            if not group:
                group = await asyncio.to_thread(GroupRun.start, "hermes", room, event.source.user_id,
                                                turn.progress.run_id, task=task, steer_media=True)
            if group:
                pending.extend(await asyncio.to_thread(group.poll))
            while pending:
                control = pending[0]
                agent = runner._running_agents.get(session_key) if runner else None
                if stop or done.is_set():
                    await asyncio.to_thread(group.settle, pending.pop(0), "rejected", "run_ending")
                elif agent is None:
                    break
                elif control["action"] == "stop":
                    from agent.interrupt_compat import request_hard_interrupt
                    if not request_hard_interrupt(agent):
                        break
                    if ordinary:
                        ordinary.group_stopping = True
                    else:
                        event._agentteams_operator_stop = True
                    stop = pending.pop(0)
                else:
                    from hermes_matrix.prompt_origin import revoke
                    revoke()
                    key = control["key"]
                    body = control["body"]
                    if control.get("kind") in {"image", "file"}:
                        if "cached_path" not in control:
                            msgtype = "m.image" if control["kind"] == "image" else "m.file"
                            kind, mime, voice = adapter._classify_inbound_media(msgtype, control.get("mimetype", ""), {})
                            try:
                                control["cached_path"] = await adapter._download_and_cache_media(
                                    control["mxc_url"], control["event_id"], None, kind, mime, voice, control["filename"])
                            except Exception:
                                control["cached_path"] = None
                        if not control["cached_path"] or done.is_set():
                            await asyncio.to_thread(group.settle, pending.pop(0), "rejected", "run_ending")
                            continue
                        body += f"\nMatrix attachment: {control['cached_path']}"
                    text = supplement_text(control["event_id"], body)
                    turn.supplements[key] = {"text": text, "agent": agent, "control": control,
                                             "group_receipts": receipts}
                    if not agent.steer(text, ticket=key):
                        turn.supplements.pop(key, None)
                        break
                    pending.pop(0)
            try:
                await asyncio.wait_for(done.wait(), 0.5 if group else 2)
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
                    withdrawn = item["agent"].withdraw_steer(key)
                    turn.supplements.pop(key, None)
                    reason = "run_ending" if withdrawn else "run_ended"
                    await asyncio.to_thread(group.settle, item["control"], "rejected", reason)
            for control in pending:
                await asyncio.to_thread(group.settle, control, "rejected", "run_ending")
            if stop:
                if task:
                    if not await asyncio.to_thread(report_task_stop, task):
                        status = "failed"
                        await asyncio.to_thread(group.settle, stop, "rejected", "task_report_unconfirmed")
                        raise RuntimeError("Interrupted Task report could not be confirmed")
                else:
                    await asyncio.to_thread(ordinary.matrix.message_cancel, ordinary.identity)
                await asyncio.to_thread(group.settle, stop, "stopped")
                status = "stopped"
        finally:
            if group:
                await asyncio.to_thread(group.close, status)
