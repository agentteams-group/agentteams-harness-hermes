"""Route durable ordinary room inputs to Hermes or deliver their saved replies."""
import asyncio
from contextvars import ContextVar
from copy import copy
from dataclasses import dataclass
from functools import wraps
from types import SimpleNamespace
import json
import logging
import traceback
import time

from task_coordination import requires_room_history
from leader_room_input import is_leader_intake, quiet_leader_result, triage_prompt
from task_recovery import RecoveryConflict
from worker_sessions import WorkerSessions
from worker_matrix_history import history_blocking
from worker_matrix_state import matrix_event_key
from hermes_matrix.session_cache import session_fingerprint

logger = logging.getLogger(__name__)
# The pinned gateway copies this context when it submits the agent worker thread.
ordinary_turn = ContextVar("hermes_ordinary_turn", default=None)


def public_reply(text, intake):
    from gateway.run_turn import _unexpected_silence_reply
    if text.strip() == _unexpected_silence_reply():
        return "NO_REPLY" if intake else "本次未生成有效回复，请重试或补充具体要求。"
    if intake:
        from leader_room_input import leader_result
        return leader_result(text)
    return text


async def quiet_intake(adapter, turn, event, session_key):
    result = await adapter._process_managed_message(event, session_key)
    current = await asyncio.to_thread(turn.matrix.message, turn.identity["event_key"])
    # The native adapter may skip its send hook on an empty final response.
    if current["recovery"] == "resume":
        await asyncio.to_thread(turn.matrix.message_save_reply, turn.identity, "NO_REPLY")
        await asyncio.to_thread(turn.matrix.message_complete, turn.identity)
    return result


def native_gateway_restoring(adapter):
    """Keep durable work pending while Hermes queues inbound messages during startup."""
    runner = getattr(getattr(adapter, "_message_handler", None), "__self__", None)
    return bool(getattr(runner, "_startup_restore_in_progress", False))


def execute_tools(matrix, identity, native, agent, assistant, messages, effective_task_id, api_call_count):
    # Only the resolver installed by our current native frame delegates to the
    # canonical authority. A similarly named external MCP tool does not.
    from hermes_matrix.public_tasks import current_turn, is_canonical_task_call
    public = current_turn.get()
    canonical = [call for call in assistant.tool_calls if public and is_canonical_task_call(call)]
    business = [call for call in assistant.tool_calls if call not in canonical]
    saved = None
    if business:
        calls = [{"id": call.id, "name": call.function.name, "arguments": call.function.arguments} for call in business]
        operation = matrix.message_begin_tools(identity, calls)
        selected = copy(assistant)
        selected.tool_calls = business
        offset = len(messages)
        native(agent, selected, messages, effective_task_id, api_call_count)
        from hermes_matrix.mcp_outcomes import unconfirmed
        if unconfirmed(agent, messages[offset:]):
            raise RecoveryConflict("Native Hermes tool effect requires verification")
        from hermes_matrix.mcp_outcomes import receipts
        results = receipts(agent, messages[offset:])
        saved = matrix.message_finish_tools(identity, operation, results)
    if canonical:
        selected = copy(assistant)
        selected.tool_calls = canonical
        native(agent, selected, messages, effective_task_id, api_call_count)
    return saved or matrix.message_current(identity)


def install_ordinary_guard():
    from run_agent import AIAgent
    from gateway import run_turn_runner
    original = AIAgent._execute_tool_calls
    if getattr(original, "_agentteams_ordinary", False):
        return

    @wraps(original)
    def guarded(agent, assistant_message, messages, effective_task_id, api_call_count=0):
        turn = ordinary_turn.get()
        if turn is None:
            return original(agent, assistant_message, messages, effective_task_id, api_call_count)
        # Nested agents run inside their parent's already fenced tool call.
        if agent.session_id != turn.session.session_id:
            raise RecoveryConflict("Ordinary tool batch belongs to another native session")
        scope = ordinary_turn.set(None)
        try:
            saved = execute_tools(turn.matrix, turn.identity, original, agent, assistant_message, messages, effective_task_id, api_call_count)
            turn.checkpoint_digest = saved["checkpoint_digest"]
        finally:
            ordinary_turn.reset(scope)

    native_held = run_turn_runner.stream_held
    # Native held-stream mode still runs the full model turn. Only the final
    # text is published, after its bytes and stable transaction are durable.
    run_turn_runner.stream_held = lambda: ordinary_turn.get() is not None or native_held()
    AIAgent._execute_tool_calls = guarded
    guarded._agentteams_ordinary = True


def _media_checkpoint(key, claimed, entry, text):
    # The serialized recovery prompt would otherwise expose encrypted media keys
    # and ask the model to fetch an MXC reference it cannot resolve.
    from worker_matrix_state import WorkerMatrix
    content = {"msgtype": entry["input"]["content"]["msgtype"], "body": text}
    safe = {**entry, "input": {**entry["input"], "content": content}}
    return WorkerMatrix._message_view(key, {**claimed, "input": safe})["resume_text"]


class PendingInputs:
    def __init__(self, adapter, matrix):
        self.adapter, self.matrix = adapter, matrix
        self.lock = asyncio.Lock()
        self.live = {}
        self.running = set()
        # Only remember the room of immutable context inputs, never message
        # content, control results, authorization or mutable execution state.
        self.context_rooms = {}

    async def permitted(self, room, sender, *, thread=None):
        adapter = self.adapter
        is_dm = await adapter._is_dm_room(room)
        return (not adapter._is_self_sender(sender) and not adapter._is_system_or_bridge_sender(sender)
                and not any(pattern.search(sender) for pattern in adapter._ignored_user_patterns)
                and await adapter._is_allowed_matrix_room_event(room)
                and adapter._dual_allow.permits(sender, is_dm=is_dm)
                and adapter._is_sender_authorized(sender, chat_type="dm" if is_dm else "group", chat_id=room, thread_id=thread) is True)

    async def drain(self):
        if self.lock.locked() or native_gateway_restoring(self.adapter) or getattr(self.adapter, "_client", None) is None:
            return
        async with self.lock:
            snapshot = await asyncio.to_thread(self.matrix.load)
            live, self.live = self.live, {}
            keys = snapshot["state"]["pending"]
            self.context_rooms = {key: self.context_rooms[key] for key in keys if key in self.context_rooms}
            if not keys:
                return
            joined = None
            busy = set()
            history = {}
            unknown = [key for key in keys if key not in self.context_rooms]
            cached = await asyncio.to_thread(self.matrix.read_batch, unknown) if unknown and snapshot.get("input_batch") is True else {}
            for key in keys:
                if key in self.context_rooms:
                    history.setdefault(self.context_rooms[key], []).append(key)
                    continue
                try:
                    entry = cached[key] if key in cached else await asyncio.to_thread(self.matrix.input, key)
                    if entry is None:
                        raise RecoveryConflict("Pending Matrix input disappeared")
                except Exception as exc:
                    logger.warning("Matrix input %s remains pending (%s)", key, type(exc).__name__)
                    continue
                room = entry["room_id"]
                if entry["intent"] == "context":
                    self.context_rooms[key] = room
                    history.setdefault(room, []).append(key)
                    continue
                if entry["intent"] == "control":
                    try:
                        if (key not in self.running and not entry.get("native_commit")
                                and (not history_blocking(snapshot, room, entry)
                                     or not await asyncio.to_thread(requires_room_history, entry, str(self.adapter._user_id)))):
                            if joined is None:
                                joined = set(await self.adapter._client.get_joined_rooms())
                            if room not in joined:
                                continue
                            await self.resume_control(key, entry)
                    except Exception as exc:
                        logger.warning("Matrix control %s remains pending (%s)", key, type(exc).__name__)
                    continue
                if entry["intent"] not in {"message", "task_notification"}:
                    continue
                if entry["intent"] == "task_notification" and entry.get("native_commit"):
                    continue
                if key in self.running:
                    busy.add(room)
                    continue
                try:
                    if joined is None:
                        joined = set(await self.adapter._client.get_joined_rooms())
                    if room not in joined:
                        continue
                    if entry["intent"] == "task_notification":
                        if ((not history_blocking(snapshot, room, entry)
                                     or not await asyncio.to_thread(requires_room_history, entry, str(self.adapter._user_id)))
                                and await self.adapter._is_allowed_matrix_room_event(room)):
                            await self.resume_assignment(entry)
                        continue
                    relation = entry["input"]["content"].get("m.relates_to")
                    relation = relation if isinstance(relation, dict) else {}
                    thread = relation.get("event_id") if relation.get("rel_type") == "m.thread" else None
                    if not await self.permitted(room, entry["input"]["sender"], thread=thread):
                        continue
                    view = await asyncio.to_thread(self.matrix.message, key)
                    if view["recovery"] == "backfill":
                        continue
                    if room in busy and view["recovery"] == "resume":
                        continue
                    if view["recovery"] == "resume" and not is_leader_intake(entry) and not entry.get("promoted_for"):
                        # A Task steer owns its durable claim. Polling a pending
                        # ticket must not spend ordinary message retries.
                        from hermes_matrix.task_inputs import steer
                        if await steer(self.adapter, entry) is not None:
                            busy.add(room)
                            continue
                    native = live.get(key)
                    context = []
                    if (view["recovery"] == "resume" and native is None and history.get(room)
                            and self.adapter._history.limit
                            and await asyncio.to_thread(requires_room_history, entry, str(self.adapter._user_id))):
                        recent = history[room][-self.adapter._history.limit:]
                        missing = [k for k in recent if k not in cached]
                        if missing and snapshot.get("input_batch") is True:
                            cached.update(await asyncio.to_thread(self.matrix.read_batch, missing))
                        for k in recent:
                            item = cached[k] if k in cached else await asyncio.to_thread(self.matrix.input, k)
                            if not item or item["intent"] != "context" or item["room_id"] != room:
                                raise RecoveryConflict("Pending Matrix context changed")
                            context.append(item)
                    claimed = await asyncio.to_thread(self.matrix.message_claim, key)
                    mode = claimed["recovery"]
                    if mode == "deliver":
                        await self.deliver(claimed)
                    elif mode == "resume":
                        busy.add(room)
                        await self.resume(key, claimed, native, context)
                except Exception as exc:
                    if entry["intent"] == "message" and joined is not None and key not in self.running:
                        await asyncio.to_thread(self.matrix.message_recovery_failed, key)
                    busy.add(room)
                    # Do not log message text, exception arguments or credentials.
                    frame = traceback.extract_tb(exc.__traceback__)[-1]
                    logger.warning("Matrix work %s remains pending (%s in %s:%d)", key, type(exc).__name__, frame.name, frame.lineno)

    async def resume_control(self, key, entry):
        from task_coordination import IgnoredNotification, notification
        source = entry["input"]
        if "org.agentteams.coordination" not in source["content"]:
            control = source["content"].get("com.agentteams.control")
            if (not isinstance(control, dict) or control.get("action") not in {"stop", "steer"}
                    or control.get("agent_id") != self.adapter._user_id):
                return
            room, sender = entry["room_id"], source["sender"]
            run = self.adapter._direct_runs.get(room)
            if (not run or run["task"].done() or run["event"].message_id != control.get("run_id")
                    or run["event"].source.user_id != sender
                    or not await self.permitted(room, sender)):
                return
            from gateway.platforms.event import MessageEvent
            event = MessageEvent(text=source["content"].get("body", ""),
                source=self.adapter.build_source(chat_id=room, chat_type="dm", user_id=sender),
                message_id=entry["event_id"], raw_message=source["content"], allow_gateway_control=False)
            await self.adapter.handle_message(event)
            if control["action"] == "stop":
                self.running.add(key)
            return
        try:
            packet = await asyncio.to_thread(notification, source["content"], entry["room_id"],
                source["sender"], str(self.adapter._user_id), event_id=entry["event_id"])
        except IgnoredNotification:
            return
        if not packet or packet["meta"]["teamharness_coordination"]["kind"] == "task_assigned":
            return
        if not await self.adapter._is_allowed_matrix_room_event(entry["room_id"]):
            return
        event = SimpleNamespace(room_id=entry["room_id"], event_id=entry["event_id"], sender=source["sender"], content=source["content"])
        if await self.adapter._dispatch_coordination(event, packet):
            self.running.add(key)

    async def resume_assignment(self, entry):
        # A limited batch may have withheld native admission after the source
        # was retained. Revalidate its original receipt and exact Task scope.
        from task_coordination import IgnoredNotification, notification
        work = entry.get("work") or {}
        if work.get("kind") != "task" or not work.get("team_id") or not work.get("task_id"):
            raise RecoveryConflict("Stored assignment has no Worker Task scope")
        source = entry["input"]
        try:
            packet = await asyncio.to_thread(notification, source["content"], entry["room_id"],
                source["sender"], str(self.adapter._user_id), event_id=entry["event_id"])
        except IgnoredNotification:
            return
        canonical = packet["meta"]["teamharness_coordination"] if packet else {}
        if canonical.get("kind") != "task_assigned" or canonical.get("task_id") != work["task_id"]:
            raise RecoveryConflict("Stored notification and current assignment differ")
        event = SimpleNamespace(event_id=entry["event_id"], sender=source["sender"], room_id=entry["room_id"])
        await self.adapter._recover_tasks(work["task_id"], only_team=work["team_id"], source_event=event)

    async def deliver(self, saved):
        if is_leader_intake(saved["input"]) and quiet_leader_result(saved["saved_result"]):
            await asyncio.to_thread(self.matrix.message_complete, saved["identity"])
            return None
        from hermes_matrix.saved_reply import deliver, check_binding
        if saved["recovery"] != "deliver" or saved["execution"]["state"] != "active":
            raise RecoveryConflict("Worker cannot send an unowned or unverified reply")
        entry = saved["input"]
        relation = entry["input"]["content"].get("m.relates_to")
        relation = relation if isinstance(relation, dict) else {}
        reply = {"m.in_reply_to": {"event_id": entry["event_id"]}}
        if relation.get("rel_type") == "m.thread" and relation.get("event_id"):
            reply.update(rel_type="m.thread", event_id=relation["event_id"], is_falling_back=True)
        async def bind(cp):
            fresh = await asyncio.to_thread(self.matrix.message_checkpoint, saved["identity"], cp)
            check_binding(saved["execution"], cp, fresh)
        result = await deliver(self.adapter._client, entry["room_id"], saved["execution"]["checkpoint"],
            saved["saved_result"], {"msgtype": "m.text", "m.relates_to": reply}, bind)
        await asyncio.to_thread(self.matrix.message_delivered, saved["identity"], str(result))
        return str(result)

    async def resume(self, key, claimed, native_event, history):
        context = getattr(self.adapter, "_room_context", None)
        room = claimed["input"]["room_id"]
        if context is None:
            return await self._resume_native(key, claimed, native_event, history)
        if room in context.retired:
            return
        context.admitting.add((room, key))
        try:
            return await self._resume_native(key, claimed, native_event, history)
        finally:
            context.admitting.discard((room, key))

    async def _resume_native(self, key, claimed, native_event, history):
        from gateway.platforms.event import MessageEvent
        entry = claimed["input"]
        if entry.get("promoted_for"):
            from worker_matrix_state import dispatch_input
            entry = dispatch_input(entry)
        room, event_id = entry["room_id"], entry["event_id"]
        sender, content = entry["input"]["sender"], entry["input"]["content"]
        if entry.get("promoted_for") and self.adapter._session_receipts:
            # The Matrix event is still a group control on the wire. Seed the
            # receipt scanner so it can verify this ordinary native input.
            self.adapter._session_receipts.enqueue(room, event_id, "received")
        runner = getattr(self.adapter._message_handler, "__self__", None)
        if runner is None or getattr(runner, "session_store", None) is None:
            raise RecoveryConflict("Native Hermes session store is unavailable")
        if native_event is None:
            relation = content.get("m.relates_to")
            relation = relation if isinstance(relation, dict) else {}
            thread = relation.get("event_id") if relation.get("rel_type") == "m.thread" else None
            source = self.adapter.build_source(chat_id=room, chat_type="dm" if await self.adapter._is_dm_room(room) else "group",
                user_id=sender, message_id=event_id, thread_id=thread)
            native_event = MessageEvent(text=claimed["resume_text"], source=source, message_id=event_id,
                raw_message=content, allow_gateway_control=False)
            if content.get("msgtype") in {"m.file", "m.image", "m.audio", "m.video"}:
                await self.adapter.restore_media(native_event, content)
                if claimed["execution"].get("checkpoint"):
                    native_event.text = _media_checkpoint(key, claimed, entry, native_event.text)
            # Retain only the same-room context admitted by Matrix policy.
            limit = self.adapter._history.limit
            allowed = [item["input"] for item in (history[-limit:] if limit else [])
                       if await self.permitted(room, item["input"]["sender"], thread=thread)]
            if allowed and await asyncio.to_thread(requires_room_history, entry, str(self.adapter._user_id)):
                native_event.text += "\nEarlier room messages (context only):\n" + json.dumps(allowed, ensure_ascii=False)
        elif claimed["execution"].get("checkpoint"):
            if native_event.media_urls:
                native_event.text = _media_checkpoint(key, claimed, entry, native_event.text)
            else:
                native_event.text = claimed["resume_text"] + "\n" + native_event.text
        leader_intake = is_leader_intake(entry)
        if leader_intake:
            native_event.text = triage_prompt(room, event_id, native_event.text)
            native_event._agentteams_leader_intake = True
        from .assistant_topics import admission, record_session
        private = "ordinary"
        if getattr(native_event.source, "chat_type", "") == "dm":
            private = await admission(room, str(getattr(self.adapter, "_user_id", "")), sender)
        if private == "deny":
            raise RecoveryConflict("Invalid assistant room owner")
        session_key = runner._session_key_for_source(native_event.source)
        if runner._is_session_running(session_key) or session_key in self.adapter._active_sessions:
            return
        identity = claimed["identity"]
        sessions = WorkerSessions("hermes", recovery=self.matrix.recovery)
        work = {"kind": "message", "event_key": key}
        view = await asyncio.to_thread(sessions.load, work)
        if view["generation"] != identity["generation"] or view["checkpoint_digest"] != claimed["checkpoint_digest"]:
            raise RecoveryConflict("Matrix message checkpoint changed before session selection")
        store = runner.session_store
        current = await asyncio.to_thread(store.lookup_by_session_key, session_key)
        fingerprint = await asyncio.to_thread(session_fingerprint, store, current)
        reuse = sessions.usable(view, current.session_id if current else None, fingerprint)
        shared = getattr(self.adapter, "_shared_sync", None)
        if (not reuse and shared and self.adapter._history.limit and not leader_intake
                and await asyncio.to_thread(requires_room_history, entry, str(self.adapter._user_id))):
            from .room_history import prior_turns
            native_event.text = await prior_turns(self.adapter, self.matrix, entry) + native_event.text
        session = await asyncio.to_thread(store.get_or_create_session, native_event.source, force_new=not reuse, touch_activity=False)
        if private in ("manager", "leader"):
            record_session(store, room, session)
        if not reuse or session.session_id != current.session_id:
            runner._evict_cached_agent(session_key)
        latest = await asyncio.to_thread(self.matrix.message_current, identity)
        if latest["checkpoint_digest"] != view["checkpoint_digest"]:
            raise RecoveryConflict("Native session was superseded before admission")
        native_event._agentteams_message = NativeTurn(self.matrix, identity, sessions, work, view["config_generation"],
            view["checkpoint_digest"], session, store)
        if shared and getattr(shared, "prompt_inputs", None):
            native_event._agentteams_prompt_origin = shared.prompt_inputs.take(
                {"room_id": room, "event_id": event_id, "sender": sender, "body": content.get("body")})
        self.running.add(key)
        try:
            await self.adapter.handle_message(native_event)
            if not getattr(native_event, "_gateway_accepted", False):
                raise RecoveryConflict("Native Hermes gateway deferred ordinary work")
        except BaseException:
            self.running.discard(key)
            raise



@dataclass
class NativeTurn:
    matrix: object
    identity: dict
    sessions: WorkerSessions
    work: dict
    config_generation: int
    checkpoint_digest: str
    session: object
    store: object
    group_stopping: bool = False

    def remember_input(self, agent):
        if (agent.session_id != self.session.session_id
                or not getattr(agent, "_persist_user_message_platform_id", None)
                or matrix_event_key(agent._chat_id, agent._persist_user_message_platform_id) != self.work["event_key"]):
            raise RecoveryConflict("Hermes persisted a different source or native session")
        view = self.sessions.load(self.work)
        if view["checkpoint_digest"] != self.checkpoint_digest or view["config_generation"] != self.config_generation:
            raise RecoveryConflict("Native input belongs to an older checkpoint or configuration")
        fingerprint = session_fingerprint(self.store, self.session)
        if fingerprint:
            self.sessions.remember(self.work, view, self.identity, agent.session_id, fingerprint, int(time.time()) + 86400)
