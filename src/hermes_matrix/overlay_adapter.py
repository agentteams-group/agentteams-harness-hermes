"""AgentTeams policy overlay on hermes-agent's native Matrix adapter.

This module no longer reimplements Matrix transport with ``matrix-nio``.
Instead, it subclasses hermes-agent's stock mautrix-based adapter and only
injects the AgentTeams-specific policy layer that differs from upstream:

  * outbound ``m.mentions`` enrichment for full-MXID pings
  * separate DM / group allow-lists
  * copaw-style history buffering for unmentioned group chatter
  * image downgrade when the active model has no vision capability

All transport-heavy capabilities (media upload/download, streaming edits,
typing, reactions, threads, E2EE, read receipts) stay in the upstream adapter.
"""
from __future__ import annotations

try:
    from autonomous_checks import tracks_native_activity
except ModuleNotFoundError as error:
    if error.name != "autonomous_checks":
        raise

    def tracks_native_activity(target):
        return target

import logging
import asyncio
import json
import os
import time
from pathlib import Path
import types
from contextvars import ContextVar
from typing import Any, Dict, Optional

from gateway.config import PlatformConfig
from gateway.platforms.event import MessageType
from plugins.platforms.matrix.adapter import MatrixAdapter as _NativeMatrixAdapter
from hermes_matrix.approvals import MatrixApprovals, KEY as APPROVAL_KEY

from hermes_matrix.policies import (
    DualAllowList,
    HistoryBuffer,
    apply_outbound_mentions,
)

logger = logging.getLogger(__name__)
_public_inspection_reply = ContextVar("agentteams_public_inspection_reply", default=False)
_coordination_turn = ContextVar("agentteams_task_notification", default=False)
_media_filename = ContextVar("agentteams_media_filename", default=None)
_matrix_source_event = ContextVar("agentteams_matrix_source", default=None)
try:
    from runtime_observability import event as trace_event
except ImportError:
    def trace_event(*args, **kwargs):
        pass  # Standalone packages can run without container logging.

try:
    from agentteams_receipts import Receipts, capture_audience, credentials, matrix_request
except ModuleNotFoundError:
    Receipts = None  # Standalone older installations do not advertise support.
_IMAGE_FILENAME_EXTENSIONS = frozenset({
    ".png",
    ".jpg",
    ".jpeg",
    ".gif",
    ".webp",
    ".bmp",
    ".tiff",
    ".tif",
    ".heic",
    ".heif",
})


def _truthy_env(name: str, default: bool = False) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("true", "1", "yes", "on")


def _is_commandish(text: str) -> bool:
    return (text or "").startswith(("/", "!"))


def _normalize_image_body(body: str) -> str:
    """Drop Matrix transport filenames so image-only messages stay image-first.

    Matrix image events commonly populate ``body`` with the uploaded filename
    even when the user did not provide any textual caption. Feeding that raw
    filename to Hermes causes the downstream agent to treat the turn like a
    file lookup (for example ``search_files("foo.png")``) instead of relying
    on the already-cached image plus automatic vision enrichment.
    """
    stripped = (body or "").strip()
    if not stripped:
        return ""
    if "\n" in stripped or "\r" in stripped:
        return stripped

    leaf = stripped.rsplit("/", 1)[-1].rsplit("\\", 1)[-1]
    stem, ext = os.path.splitext(leaf)
    if stem and ext.lower() in _IMAGE_FILENAME_EXTENSIONS:
        return ""
    return stripped


def _describe_dropped_media(source_content: dict, fallback_body: str) -> str:
    """Return a copaw-style textual summary for a media event."""
    body = (fallback_body or "").strip()
    msgtype = source_content.get("msgtype", "")
    if msgtype == "m.image":
        return f"[sent an image: {body}]" if body else "[sent an image]"
    if msgtype == "m.file":
        return f"[sent a file: {body}]" if body else "[sent a file]"
    if msgtype == "m.audio":
        return f"[sent audio: {body}]" if body else "[sent audio]"
    if msgtype == "m.video":
        return f"[sent a video: {body}]" if body else "[sent a video]"
    return body


class MatrixAdapter(_NativeMatrixAdapter):
    """Thin subclass that overlays AgentTeams policy on hermes native Matrix."""

    _session_receipts = None
    _room_context = None
    _resume_task = None

    def __init__(self, config: PlatformConfig):
        super().__init__(config)
        self._dual_allow = DualAllowList.from_env()
        self._history = HistoryBuffer.from_env()
        self._vision_enabled = _truthy_env("MATRIX_VISION_ENABLED", default=False)
        self._session_receipts = Receipts(os.getenv("AGENTTEAMS_WORKER_HOME") or os.environ["HOME"]) if Receipts else None
        self._direct_runs: dict[str, dict] = {}
        self._task_runs: dict[str, dict] = {}
        self._dashboard_approvals = MatrixApprovals(self._send_dashboard_approval)
        self._recovered_admissions = set()
        self._task_recovery_lock = asyncio.Lock()
        if os.getenv("AGENTTEAMS_CONTROLLER_URL") and os.getenv("AGENTTEAMS_PROCESS_ID"):
            from hermes_matrix.input_commit import install_native_input_guard
            install_native_input_guard()

    async def _recover_tasks(self, only_task=None, *, only_team=None, claim_only=False, source_event=None):
        if not os.getenv("AGENTTEAMS_CONTROLLER_URL") or not os.getenv("AGENTTEAMS_PROCESS_ID"):
            return
        from task_recovery import Recovery, enabled
        if not enabled():
            return
        async with self._task_recovery_lock:
            await self._recover_tasks_serial(only_task, only_team=only_team, claim_only=claim_only, source_event=source_event)

    @tracks_native_activity
    async def _recover_tasks_serial(self, only_task, *, only_team, claim_only, source_event):
        from task_recovery import Recovery, RecoveryConflict
        from worker_matrix_state import WorkerMatrix
        from worker_sessions import WorkerSessions
        from hermes_matrix.session_cache import session_fingerprint
        recovery = Recovery(device_delivery=True)
        await asyncio.to_thread(WorkerMatrix("hermes", recovery=recovery).start)
        sessions = WorkerSessions("hermes", recovery=recovery)
        snapshot = await asyncio.to_thread(recovery.discover)
        from gateway.platforms.event import MessageEvent
        for entry in snapshot["tasks"]:
            task_id, team = entry["task"]["task_id"], entry["team_id"]
            if only_task is not None and task_id != only_task:
                continue
            if only_team is not None and team != only_team:
                continue
            if source_event and entry["task"].get("room_id") != str(source_event.room_id):
                continue
            claimed = await asyncio.to_thread(recovery.claim, snapshot, entry)
            if claim_only:
                # Native connect has not installed a Matrix client yet.
                continue
            from runtime_control import retired_task_runs, retired_run_delivered
            for ending in retired_task_runs(team, claimed['task'], recovery.process):
                from mautrix.types import EventType
                ending_event = await self._client.send_message_event(ending['room_id'], EventType.ROOM_MESSAGE, ending['content'], txn_id=ending['transaction'])
                retired_run_delivered(recovery.process, ending['transaction'], ending_event)
            task = claimed["task"]
            if task["execution"]["state"] == "needs_verification":
                trace_event("task.recovery.verify", task_id=task_id, team_id=team,
                    generation=task["execution"]["generation"])
                continue
            admission = (team, task_id, task["execution"]["generation"])
            cp = task["execution"].get("checkpoint") or {}
            room = task["room_id"]
            if cp.get("delivery") == "pending":
                from hermes_matrix.saved_reply import task_reply
                result = await task_reply(self, recovery, task_id, team, room, claimed, claimed["saved_result"])
                await asyncio.to_thread(recovery.delivered, task_id, team, str(result))
                task = await asyncio.to_thread(recovery.current, task_id, team)
                if task is None:
                    continue
            if task["status"] == "submitted":
                continue
            if admission in self._recovered_admissions:
                continue
            runner = getattr(self._message_handler, "__self__", None)
            if runner is None or getattr(runner, "session_store", None) is None:
                raise RuntimeError("native Hermes session store is unavailable for Task recovery")
            store = runner.session_store
            work = {"kind": "task", "team_id": team, "task_id": task_id}
            view = await asyncio.to_thread(sessions.load, work)
            if view["generation"] != task["execution"]["generation"] or view["checkpoint_digest"] != recovery.digest(task["execution"].get("checkpoint")):
                raise RecoveryConflict("Task checkpoint advanced before native session selection")
            descriptor = view["cache"] or {}
            cached = next((session for session in await asyncio.to_thread(store.list_sessions)
                if session.session_id == descriptor.get("native_ref")), None)
            digest = await asyncio.to_thread(session_fingerprint, store, cached)
            if not sessions.usable(view, cached.session_id if cached else None, digest):
                cached = None
            # Recovery is a trusted local admission, never a forged Matrix
            # source event or a migrated foreign native session.
            event = MessageEvent(text=recovery.resume_text({**task, "team_id": team, "spec": claimed["spec"]}),
                source=self.build_source(chat_id=room, chat_type="group",
                    user_id=str(source_event.sender if source_event else
                        cached.origin.user_id if cached and cached.origin else self._user_id)),
                message_id=str(source_event.event_id) if source_event else "recovery:"+team+"/"+task_id+":"+str(task["execution"]["generation"]), raw_message={},
                internal=True, allow_gateway_control=False)
            event._agentteams_recovery = {"task_id": task_id, "team_id": team,
                **{key: task["execution"][key] for key in ("generation", "instance_id", "process_id")}}
            session_key = runner._session_key_for_source(event.source)
            if room in self._task_runs or runner._is_session_running(session_key) or session_key in self._active_sessions:
                # Leave the durable assignment unadmitted for the next sync.
                # A recovered turn and a Leader notification may have different
                # session keys but share the room's single Task input route.
                continue
            current = await asyncio.to_thread(store.lookup_by_session_key, session_key)
            reuse = bool(cached and current and current.session_id == cached.session_id)
            # The SDK also checks its own expiration and persisted session row.
            # Only a matching shared checkpoint permits attempting native reuse.
            session = await asyncio.to_thread(store.get_or_create_session,
                event.source, force_new=not reuse, touch_activity=False)
            if not reuse or session.session_id != cached.session_id:
                # SessionStore routing alone does not replace a warm AIAgent:
                # its cached transcript would keep writing the previous row.
                runner._evict_cached_agent(session_key)
            event._agentteams_recovery["session_id"] = session.session_id
            trace_event("task.recovery.session", task_id=task_id, team_id=team,
                generation=task["execution"]["generation"], session_id=session.session_id,
                checkpoint_version=cp.get("version", 0), reused=bool(reuse and session.session_id == cached.session_id))
            current = await asyncio.to_thread(recovery.current, task_id, team)
            if (not self._owns_recovery(current, event._agentteams_recovery, recovery.process)
                    or recovery.digest(current["execution"].get("checkpoint")) != view["checkpoint_digest"]):
                raise RuntimeError("Task execution changed before native recovery admission")
            await self.handle_message(event)
            if not getattr(event, "_gateway_accepted", False):
                raise RuntimeError("native Hermes gateway did not admit recovered Task")
            self._recovered_admissions.add(admission)

    @staticmethod
    def _owns_recovery(task, identity, process, *, delivery=False):
        execution = task.get("execution", {}) if task else {}
        statuses = {"in_progress", "assigned", "submitted"} | ({"completed"} if delivery else set())
        return bool(task and task["status"] in statuses
            and execution.get("runtime") == "hermes"
            and execution.get("state") in ({"active", "released"} if delivery else {"active"})
            and identity["process_id"] == process
            and all(execution.get(key) == identity[key] for key in ("generation", "instance_id", "process_id")))

    async def _remember_task_session(self, recovery, identity, saved, session_key):
        from worker_sessions import WorkerSessions
        from task_recovery import RecoveryConflict, RecoveryUnavailable
        from hermes_matrix.session_cache import session_fingerprint
        if saved.get("task", {}).get("status") in {"submitted", "completed"}:
            return
        runner = getattr(self._message_handler, "__self__", None)
        store = runner.session_store if runner else None
        entry = await asyncio.to_thread(store.lookup_by_session_key, session_key) if store else None
        if not entry or entry.session_id != identity["session_id"]:
            return
        try:
            sessions = WorkerSessions("hermes", recovery=recovery)
            work = {"kind": "task", "team_id": identity["team_id"], "task_id": identity["task_id"]}
            view = await asyncio.to_thread(sessions.load, work)
            if view["checkpoint_digest"] != recovery.digest(saved["execution"]["checkpoint"]):
                return # Do not relabel old native content with a newer checkpoint.
            digest = await asyncio.to_thread(session_fingerprint, store, entry)
            if not digest:
                return
            expires = int(time.time()) + 86400
            await asyncio.to_thread(sessions.remember, work, view, identity, entry.session_id, digest, expires)
            trace_event("task.recovery.cache", task_id=identity["task_id"], team_id=identity["team_id"],
                session_id=entry.session_id, native_digest=digest, expires_at=expires,
                checkpoint_digest=view["checkpoint_digest"])
        except (RecoveryConflict, RecoveryUnavailable) as exc:
            # Delivery already committed; an optional stale/unavailable cache
            # must rebuild on restart rather than replace the saved reply.
            trace_event("task.recovery.cache_skipped", task_id=identity["task_id"], error_type=type(exc).__name__)

    async def _send_final_text(self, event, session_key, text_content, metadata,
                               is_ephemeral_response, ephemeral_ttl, record_delivery):
        if _coordination_turn.get() == "task_persist":
            from leader_room_input import leader_result
            answer = leader_result(text_content)
            if answer == "NO_REPLY":
                return
            token = _public_inspection_reply.set(True)
            try:
                return await super()._send_final_text(event, session_key, answer, metadata,
                    is_ephemeral_response, ephemeral_ttl, record_delivery)
            finally:
                _public_inspection_reply.reset(token)
        if (_coordination_turn.get() == "main_task_ready" and text_content.strip() in {"", "NO_REPLY"}):
            return
        from hermes_matrix.progress import current_progress
        display = current_progress.get()
        ordinary = getattr(event, "_agentteams_message", None)
        identity = getattr(event, "_agentteams_recovery", None)

        def delivered(result):
            record_delivery(result)
            if not result.success or not result.message_id:
                return
            if display and text_content.strip() not in {"", "NO_REPLY"}:
                display.replied = True
            if (not ordinary and not identity and os.getenv("AGENTTEAMS_AGENT_ROLE") == "manager"
                    and self._session_receipts and event.message_id):
                self._session_receipts.enqueue(event.source.chat_id, event.message_id, "completed")

        if ordinary:
            if ordinary.group_stopping:
                return
            from hermes_matrix.message_execution import public_reply
            text_content = public_reply(text_content, getattr(event, "_agentteams_leader_intake", False))
            saved = await asyncio.to_thread(ordinary.matrix.message_save_reply, ordinary.identity, text_content)
            reply_id = await self._pending_matrix.deliver(saved)
            delivered(types.SimpleNamespace(success=True, message_id=reply_id))
            return
        if identity and getattr(event, "_agentteams_operator_stop", False):
            return
        if not identity:
            return await super()._send_final_text(event, session_key, text_content, metadata,
                is_ephemeral_response, ephemeral_ttl, delivered)
        from task_recovery import Recovery
        recovery = Recovery(device_delivery=True)
        task_id, team = identity["task_id"], identity["team_id"]
        from task_recovery import RecoveryConflict
        # The recovery scan can deliver the same saved reply. Serialize the
        # ownership check, Matrix send and checkpoint acknowledgement with it.
        async with self._task_recovery_lock:
            current = await asyncio.to_thread(recovery.current, task_id, team)
            if not self._owns_recovery(current, identity, recovery.process, delivery=True):
                raise RecoveryConflict("Native Task final callback was replaced or cancelled")
            saved, text_content = await asyncio.to_thread(recovery.prepare_reply, task_id, team, text_content)
            cp = saved["execution"]["checkpoint"]
            if cp.get("delivery") == "delivered":
                delivered(types.SimpleNamespace(success=True, message_id=cp["reply_event"]))
                return
            from hermes_matrix.saved_reply import task_reply
            result = await task_reply(self, recovery, task_id, team, event.source.chat_id, saved, text_content)
            saved = await asyncio.to_thread(recovery.delivered, task_id, team, str(result))
        delivered(types.SimpleNamespace(success=True, message_id=str(result)))
        # The pinned SDK persists its final transcript before this send hook.
        await self._remember_task_session(recovery, identity, saved, session_key)

    async def _accept_matrix_input(self, room, sender, event_id, content, intent, *, task_id=None, leader_intake=False):
        from task_recovery import enabled
        if not enabled():
            return
        from worker_matrix_state import WorkerMatrix
        source = _matrix_source_event.get()
        timestamp = getattr(source, "timestamp", None)
        if timestamp is None and str(getattr(source, "type", "")) == "org.agentteams.coordination":
            # Mautrix preserves custom event timestamps in its wire representation.
            timestamp = source.serialize().get("origin_server_ts")
        decoded = {"sender": sender, "type": str(getattr(source, "type", "m.room.message")),
            "origin_server_ts": int(timestamp or 0), "content": content}
        shared = getattr(self, "_shared_sync", None)
        if shared is not None:
            from hermes_matrix.sync_state import current_admission
            admission = current_admission()
            if admission is not None:
                return await admission.retain(shared.matrix, room, event_id, decoded, intent, task_id, leader_intake=leader_intake)
        async with self._task_recovery_lock:
            return await asyncio.to_thread(WorkerMatrix("hermes").accept,
                room, event_id, decoded, intent, task_id=task_id, **({"leader_intake": True} if leader_intake else {}))

    async def _load_interrupted(self):
        self._interrupted = {}
        if os.getenv("AGENTTEAMS_AGENT_ROLE") == "manager" and self._session_receipts and self._user_id:
            saved = await asyncio.to_thread(self._session_receipts.pending_direct, self._user_id)
            self._interrupted = {(room, source): sender for room, source, sender in saved}

    async def _resume_direct(self):
        from copy import copy
        while self._interrupted:
            for key, sender in list(self._interrupted.items()):
                room, source = key
                try:
                    members = await self._client.get_joined_members(room)
                    event = await self._client.get_event(room, source)
                    if (set(members) != {self._user_id, sender} or not self._dual_allow.permits(sender, is_dm=True)
                            or str(event.room_id) != room or str(event.event_id) != source
                            or str(event.sender) != sender or str(event.type) != "m.room.message"):
                        await asyncio.to_thread(self._session_receipts.finish_direct, self._user_id, room, source)
                        self._interrupted.pop(key)
                        continue
                    # Only a verified, previously running input may pass the
                    # native startup age filter. Keep the original session ID.
                    resumed = copy(event)
                    resumed.timestamp = 0
                    self._interrupted.pop(key)
                    await self._on_room_message(resumed)
                except Exception:
                    self._interrupted[key] = sender
                    logger.warning("Manager direct input recovery deferred", exc_info=True)
            if self._interrupted:
                await asyncio.sleep(10)

    async def _on_room_message(self, event):
        if getattr(self, "_interrupted", None) and (str(event.room_id), str(event.event_id)) in self._interrupted:
            return
        if (os.getenv("AGENTTEAMS_AGENT_ROLE") == "manager" and self._session_receipts
                and await asyncio.to_thread(self._session_receipts.was_completed, str(event.room_id), str(event.event_id))):
            return
        token = _matrix_source_event.set(event)
        error = None
        try:
            return await self._on_matrix_input(event)
        except Exception as exc:
            error = exc
            raise
        finally:
            if getattr(self, "_shared_sync", None) is not None:
                from hermes_matrix.sync_state import current_admission
                admission = current_admission()
                if admission is not None:
                    admission.error = error
                    admission.ready.set()
            _matrix_source_event.reset(token)

    async def _on_matrix_input(self, event):
        content = getattr(event, "content", None)
        content = content if isinstance(content, dict) else content.serialize() if hasattr(content, "serialize") else {}
        if str(getattr(event, "type", "")) == "org.agentteams.coordination" and "org.agentteams.coordination" not in content:
            return
        if "org.agentteams.coordination" not in content and content.get("org.agentteams.progress_only") is not True:
            if getattr(self, "_shared_sync", None) is not None:
                from leader_room_input import is_automatic_delegation_return
                raw = {"sender": str(event.sender), "content": content}
                if await asyncio.to_thread(is_automatic_delegation_return, str(event.room_id), raw, str(self._user_id)):
                    return
            return await super()._on_room_message(event)
        try:
            from task_coordination import notification
            packet = await asyncio.to_thread(notification, content, str(event.room_id), str(event.sender), str(self._user_id), event_id=str(event.event_id))
        except (ImportError, ValueError):
            return
        if not await self._is_allowed_matrix_room_event(str(event.room_id)) or self._is_duplicate_event(str(event.event_id)):
            return
        from task_recovery import enabled
        canonical = packet["meta"]["teamharness_coordination"]
        if canonical["kind"] == "task_assigned" and enabled():
            # Retain this verified Matrix source when its Task input enters
            # the native session. Startup-only recovery has no source event
            # and must never manufacture a Matrix read receipt.
            await self._accept_matrix_input(str(event.room_id), str(event.sender), str(event.event_id),
                content, "task_notification", task_id=canonical["task_id"])
            await self._recover_tasks(canonical["task_id"], source_event=event)
            return
        await self._accept_matrix_input(str(event.room_id), str(event.sender), str(event.event_id), content, "control")
        if await self._dispatch_coordination(event, packet):
            from worker_matrix_state import matrix_event_key
            if getattr(self, "_pending_matrix", None) is not None:
                self._pending_matrix.running.add(matrix_event_key(str(event.room_id), str(event.event_id)))

    async def _dispatch_coordination(self, event, packet):
        # The receipt admits your self-addressed control input without
        # weakening the native own-echo policy for ordinary messages.
        # A real Matrix event starts the native thread/session. Keep opaque
        # Controller receipt session IDs out of Matrix transport thread IDs.
        source = self.build_source(chat_id=str(event.room_id), chat_type="group",
            user_id=str(event.sender), thread_id=str(event.event_id))
        from gateway.platforms.event import MessageEvent
        content = event.content if isinstance(event.content, dict) else event.content.serialize()
        own_control = (str(event.sender) == str(self._user_id)
                       and packet["meta"]["teamharness_coordination"]["kind"] in {"handoff", "main_task_ready", "assistant_digest", "task_persist"})
        message = MessageEvent(text=packet["text"], source=source,
            message_id=str(event.event_id), raw_message=content,
            internal=own_control, allow_gateway_control=False)
        message._task_protocol_meta = packet["meta"]
        await self.handle_message(message)
        return getattr(message, "_gateway_accepted", False)

    async def _get_room_member_count(self, room_id: str) -> Optional[int]:
        # The pinned adapter's fallback uses nio's joined_members method;
        # the native transport here is mautrix, whose API returns a member map.
        if self._client is not None:
            try:
                return len(await self._client.get_joined_members(room_id))
            except Exception:
                pass  # Retain the SDK's cached/unknown classification on a lookup failure.
        return await super()._get_room_member_count(room_id)

    async def _direct_member(self, event) -> bool:
        if not event.source or not event.message_id or not self._client:
            return False
        sender = event.source.user_id
        if not self._dual_allow.permits(sender, is_dm=True):
            return False
        try:
            members = await self._client.get_joined_members(event.source.chat_id)
            return set(members) == {self._user_id, sender}
        except Exception:
            return False

    async def _execution_status(self, run, status):
        from mautrix.types import EventType, RoomID
        await self._client.send_message_event(RoomID(run["room"]), EventType.ROOM_MESSAGE, {
            "msgtype": "m.notice", "body": {
                "running": "正在执行", "stopping": "正在停止", "stopped": "已停止",
                "completed": "本轮已结束", "failed": "执行失败",
            }[status],
            "com.agentteams.execution": {
                "run_id": run["event"].message_id, "status": status,
                "capabilities": ["stop", "steer", "steer_media"], "steering_mode": "native",
                **({"message_id": run["message_id"]} if run.get("message_id") else {}),
            },
        })

    @tracks_native_activity
    async def _process_message_background(self, event, session_key):
        if self._room_context:
            await self._room_context.before_run(session_key)
        if os.getenv("AGENTTEAMS_CONTROLLER_URL") and os.getenv("AGENTTEAMS_PLUGIN_DIR"):
            from hermes_matrix.public_tasks import common, install, task_turn
            from hermes_matrix.prompt_origin import terminal_turn
            install()
            public_event = (getattr(event, "_task_protocol_meta", {}) or {}).get("teamharness_coordination")
            recovered = getattr(event, "_agentteams_recovery", None)
            if not public_event and recovered:
                task = await asyncio.to_thread(common("task_native").controller_json,
                    "tasks/" + recovered["task_id"] + "/meta")
                if task.get("task_plan_id"):
                    public_event = {"kind": "task_assigned", "task_id": task["task_id"],
                        "main_task_id": task["main_task_id"], "project_id": task.get("project_id", ""),
                        "delivery_id": task["notifyTxn"]}
            prepared, phase = {}, None
            try:
                if public_event:
                    public_event = dict(public_event)
                    if public_event["kind"] in {"handoff", "task_submitted", "main_task_ready"}:
                        phase = common("phase_recovery")
                        admission = await phase.notify(public_event["id"], event.message_id, "begin")
                        if admission.get("active") is not True:
                            return
                        if public_event["kind"] == "handoff":
                            public_event["pending_task_ids"] = admission["pending_task_ids"]
                    prepared = await asyncio.to_thread(common("task_native").invoke,
                        {"operation": "prepare_event", "event": public_event})
                    if prepared.get("ok") is False:
                        if phase and prepared.get("retryable"):
                            await phase.notify(public_event["id"], event.message_id, "retry")
                        raise RuntimeError("Public Task context is unavailable; no model turn was started")
                if not public_event and not recovered:
                    prepared = await asyncio.to_thread(common("task_native").invoke,
                        {"operation": "room_context", "room": event.source.chat_id})
                role = os.getenv("AGENTTEAMS_AGENT_ROLE", "worker")
                if role in {"manager", "leader", "team_leader"} and (public_event or {}).get("kind") != "assistant_digest":
                    arguments = {"operation": "roster", "role": role}
                    if role != "manager":
                        import yaml
                        runtime = yaml.safe_load(Path(os.environ["TEAMHARNESS_RUNTIME_CONFIG"]).read_text())
                        arguments["team"] = runtime["team"]["name"]
                    prepared["roster"] = await asyncio.to_thread(common("task_native").invoke, arguments)
                event._task_protocol_meta = {**(getattr(event, "_task_protocol_meta", {}) or {}),
                    "agent_matrix_user_id": str(self._user_id)}
                from hermes_matrix.progress import MatrixProgress, current_progress
                quiet = getattr(event, "_agentteams_leader_intake", False) or (public_event or {}).get("kind") in {"assistant_digest", "task_persist"}
                display = None if quiet else MatrixProgress(self._send_room_message, event)
                display_token = current_progress.set(display)
                failed = cancelled = False
                try:
                    origin = getattr(event, "_agentteams_prompt_origin", "")
                    async with terminal_turn(origin):
                        with task_turn(event, prepared, progress=display) as turn:
                            if public_event:
                                trace_event("coordination.native_begin", event_id=event.message_id,
                                            coordination_id=public_event.get("id", ""), phase=public_event["kind"])
                            result = await self._process_native_message_background(event, session_key)
                            if phase:
                                await turn.retry_silent_closure(phase)
                            return result
                except asyncio.CancelledError:
                    cancelled = True
                    raise
                except BaseException:
                    failed = True
                    raise
                finally:
                    try:
                        if display:
                            ordinary = getattr(event, '_agentteams_message', None)
                            stopped = getattr(event, '_agentteams_operator_stop', False) or getattr(ordinary, 'group_stopping', False)
                            await display.finish(failed=failed, cancelled=cancelled or stopped)
                    except Exception:
                        logger.exception('Matrix native progress delivery failed')
                    finally:
                        current_progress.reset(display_token)
            except BaseException as error:
                if public_event and not isinstance(error, asyncio.CancelledError):
                    trace_event("coordination.native_error", event_id=event.message_id,
                                coordination_id=public_event.get("id", ""), phase=public_event["kind"],
                                error_type=type(error).__name__)
                    logger.warning("Task coordination failed before or during native dispatch", exc_info=True)
                if phase and phase.retryable_error(error):
                    await phase.notify(public_event["id"], event.message_id, "retry")
                raise
        return await self._process_native_message_background(event, session_key)

    async def _process_native_message_background(self, event, session_key):
        ordinary = getattr(event, "_agentteams_message", None)
        if not ordinary:
            return await self._process_managed_message(event, session_key)
        from hermes_matrix.message_execution import ordinary_turn
        scope = ordinary_turn.set(ordinary)
        try:
            if getattr(event, "_agentteams_leader_intake", False):
                from hermes_matrix.message_execution import quiet_intake
                return await quiet_intake(self, ordinary, event, session_key)
            return await self._process_managed_message(event, session_key)
        finally:
            ordinary_turn.reset(scope)
            self._pending_matrix.running.discard(ordinary.identity["event_key"])

    async def _process_managed_message(self, event, session_key):
        if "org.agentteams.coordination" in (event.raw_message or {}) or getattr(event, "_agentteams_recovery", None):
            kind = (getattr(event, "_task_protocol_meta", None) or {}).get("teamharness_coordination", {}).get("kind")
            token = _coordination_turn.set(kind or True)
            recovery = getattr(event, "_agentteams_recovery", None)
            if recovery:
                self._task_runs[event.source.chat_id] = {"event": event, "session_key": session_key}
            try:
                if recovery:
                    from hermes_matrix.group_controls import run_group
                    return await run_group(self, event, session_key, super()._process_message_background)
                return await super()._process_message_background(event, session_key)
            finally:
                try:
                    if recovery:
                        from hermes_matrix.task_inputs import close
                        close(event)
                finally:
                    if recovery:
                        self._task_runs.pop(event.source.chat_id, None)
                    _coordination_turn.reset(token)
                    if getattr(self, "_pending_matrix", None) is not None:
                        from worker_matrix_state import matrix_event_key
                        self._pending_matrix.running.discard(matrix_event_key(event.source.chat_id, event.message_id))
        if not await self._direct_member(event):
            if getattr(event, "_agentteams_message", None):
                from hermes_matrix.group_controls import run_group
                return await run_group(self, event, session_key, super()._process_message_background)
            return await super()._process_message_background(event, session_key)
        room = event.source.chat_id
        from hermes_matrix.assistant_topics import admission, MANAGER_CONTEXT
        private = await admission(room, str(self._user_id), event.source.user_id)
        context = getattr(self, "_room_context", None)
        if private == "deny" or (context and room in context.retired):
            return
        if private == "manager" and not _is_commandish(event.text):
            event.text = MANAGER_CONTEXT + event.text
        ordinary = getattr(event, "_agentteams_message", None)
        shared_sync = getattr(self, "_shared_sync", None)
        recoverable = ordinary is not None and getattr(shared_sync, "group_control_recovery", False)
        if recoverable:
            await asyncio.to_thread(ordinary.matrix.group_run, event.message_id, "start", room_id=room,
                                    controllers=[event.source.user_id])
        run = {"event": event, "room": room, "task": asyncio.current_task(),
               "session_key": session_key, "stopped": False,
               "inputs": getattr(event, "_agentteams_inputs", [event.text]),
               "input_ids": getattr(event, "_agentteams_input_ids", [event.message_id])}
        journal = self._session_receipts if not ordinary and os.getenv("AGENTTEAMS_AGENT_ROLE") == "manager" else None
        if journal:
            await asyncio.to_thread(journal.start_direct, self._user_id, room, event.message_id, event.source.user_id)
        self._direct_runs[room] = run
        status = "completed"
        try:
            await self._execution_status(run, "running")
            return await super()._process_message_background(event, session_key)
        except asyncio.CancelledError:
            status = None if journal else "failed"
            raise
        except BaseException:
            status = "failed"
            raise
        finally:
            if self._direct_runs.get(room) is run:
                self._direct_runs.pop(room)
            try:
                from hermes_matrix.task_inputs import close
                close(event)
                if run["stopped"] and ordinary:
                    await asyncio.to_thread(ordinary.matrix.message_cancel, ordinary.identity)
            finally:
                if recoverable:
                    try:
                        await asyncio.to_thread(ordinary.matrix.group_run, event.message_id, "end")
                    except (OSError, ValueError):
                        logger.warning("Durable direct execution closure deferred", exc_info=True)
            if status or run["stopped"]:
                if journal:
                    await asyncio.to_thread(journal.finish_direct, self._user_id, room, event.message_id)
                await self._execution_status(run, "stopped" if run["stopped"] else status)

    async def _restore_assistant_reply(self, event, raw):
        relation = raw.get("m.relates_to")
        related = relation.get("m.in_reply_to") if isinstance(relation, dict) else None
        target = related.get("event_id") if isinstance(related, dict) else None
        sender = str(event.source.user_id)
        if not isinstance(target, str) or not target.startswith("$") or sender == str(self._user_id):
            return
        try:
            parent = await asyncio.wait_for(self._client.get_event(event.source.chat_id, target), timeout=5)
            content = parent.content if isinstance(parent.content, dict) else parent.content.serialize()
        except Exception:
            return  # Keep the original user reply available if Matrix history is temporarily unavailable.
        marker = content.get("org.agentteams.assistant_reminder")
        body = content.get("body")
        if (str(parent.event_id) != target or str(parent.type) != "m.room.message"
                or str(parent.sender) != str(self._user_id)
                or not isinstance(marker, dict) or not marker.get("requestId")
                or marker.get("recipient") != sender or not isinstance(body, str) or not body.strip()):
            return
        from json import dumps
        event.text = ("[Original assistant reminder this user replied to]\n"
                      + dumps({"event_id": target, "text": body[:12000]}, ensure_ascii=False)
                      + "\nUse the reminder as context to interpret this user's reply. "
                        "A clear confirmation of one item can proceed through the normal task workflow. "
                        "An ambiguous reply requires clarification.\n" + event.text)

    async def handle_message(self, event):
        if getattr(self, "_pending_matrix", None) is not None and not getattr(event, "_agentteams_message", None):
            from hermes_matrix.sync_state import current_admission
            from worker_matrix_state import matrix_event_key
            admission = current_admission()
            item = admission.item if admission is not None else None
            if item and item["intent"] == "message" and item["event_id"] == event.message_id:
                self._pending_matrix.live[matrix_event_key(item["room_id"], event.message_id)] = event
                return
        raw = event.raw_message
        control = raw.get("com.agentteams.control") if isinstance(raw, dict) else None
        if not isinstance(raw, dict) or "com.agentteams.control" not in raw:
            if isinstance(raw, dict):
                await self._restore_assistant_reply(event, raw)
            return await super().handle_message(event)
        if not isinstance(control, dict):
            return
        action = control.get("action")
        if action not in {"stop", "steer"} or control.get("agent_id") != self._user_id:
            return
        shared_sync = getattr(self, "_shared_sync", None)
        retained_steer = action == "steer" and getattr(shared_sync, "group_control_recovery", False)
        run = self._direct_runs.get(event.source.chat_id)
        if not run or run["event"].message_id != control.get("run_id"):
            if action == "steer" and not retained_steer:
                return await super().handle_message(event)
            return
        if event.source.user_id != run["event"].source.user_id or not await self._direct_member(event):
            return
        if self._direct_runs.get(event.source.chat_id) is not run or run["task"].done():
            if action == "steer" and not retained_steer:
                return await super().handle_message(event)
            return
        runner = getattr(self._message_handler, "__self__", None)
        if action == "steer":
            body = event.text or ""
            if raw.get("msgtype") in {"m.image", "m.file"} or getattr(event, "media_urls", None):
                paths = [path for path in getattr(event, "media_urls", None) or [] if Path(path).is_absolute() and Path(path).is_file()]
                if not paths:
                    if not retained_steer:
                        return await super().handle_message(event)
                    return
                body += f"\nMatrix attachment: {paths[0]}"
            if not body.strip():
                return
            from hermes_matrix.task_inputs import supplement_text
            text = supplement_text(event.message_id, body)
            active = run["event"]
            turn = getattr(active, "_agentteams_task_turn", None)
            ordinary = getattr(active, "_agentteams_message", None)
            if ordinary and turn and self._session_receipts:
                from worker_matrix_state import matrix_event_key
                key = matrix_event_key(run["room"], event.message_id)
                snapshot = await asyncio.to_thread(ordinary.matrix.native_input, key)
                if snapshot.get("current") or key in turn.supplements:
                    return
                agent = runner._running_agents.get(run["session_key"]) if runner else None
                while agent is None and not run["task"].done():
                    await asyncio.sleep(0.05)
                    agent = runner._running_agents.get(run["session_key"]) if runner else None
                if agent is not None and not run["task"].done():
                    turn.supplements[key] = {"text": text, "agent": agent, "direct_receipts": self._session_receipts,
                                             "room": run["room"], "event_id": event.message_id, "body": event.text}
                    if agent.steer(text, ticket=key):
                        return
                    turn.supplements.pop(key, None)

            if retained_steer:
                return  # The durable input can be retried or queued after closure.

            # The native command owns unmanaged steering and the queued
            # follow-up when completion wins admission.
            from copy import copy
            command = copy(event)
            command.text = "/steer " + text
            return await super().handle_message(command)
        # The native runner owns a worker thread. Cancelling its asyncio waiter
        # would leave shell/MCP work alive; request its hard interrupt instead.
        from agent.interrupt_compat import request_hard_interrupt
        while not run["task"].done():
            agent = runner._running_agents.get(run["session_key"]) if runner else None
            if agent is not None and request_hard_interrupt(agent):
                run["stopped"] = True
                ordinary = getattr(run["event"], "_agentteams_message", None)
                if ordinary:
                    ordinary.group_stopping = True
                await self._execution_status(run, "stopping")
                break
            await asyncio.sleep(0.05)
        await asyncio.shield(run["task"])

    async def _send_dashboard_approval(self, room_id, text, approval):
        from mautrix.types import EventType, RoomID
        return await self._client.send_message_event(
            RoomID(room_id), EventType.ROOM_MESSAGE,
            {"msgtype": "m.text", "body": text, APPROVAL_KEY: approval},
            # Let mautrix retry a committed decision with the same transaction
            # and encrypted body. Do not delay delivery of the initial prompt.
            **({"retry_count": 2} if approval.get("status") in {"approved", "rejected", "cancelled", "expired"} else {}),
        )

    async def _send_exec_approval_prompt(self, prompt):
        result = await self._dashboard_approvals.prompt(prompt)
        return result if result is not None else await super()._send_exec_approval_prompt(prompt)

    async def _connect_initial_sync(self, client):
        if not os.getenv("AGENTTEAMS_CONTROLLER_URL") or not os.getenv("AGENTTEAMS_PROCESS_ID"):
            return await super()._connect_initial_sync(client)
        from task_recovery import enabled
        if not enabled():
            return await super()._connect_initial_sync(client)
        from hermes_matrix.sync_state import NativeSync
        from hermes_matrix.message_execution import PendingInputs, install_ordinary_guard
        install_ordinary_guard()
        self._shared_sync = NativeSync(self, client)
        self._pending_matrix = PendingInputs(self, self._shared_sync.matrix)
        self._pending_matrix_ready = False
        # Each source event has its own execution and reply transaction.
        self._text_batch_delay_seconds = 0
        self._shared_sync.install()
        # The shared timeline cursor includes messages received while offline.
        # The SDK's five-second startup cutoff would discard those messages.
        self._startup_ts = 0
        await super()._connect_initial_sync(client)
        # The native initial-sync helper logs and suppresses errors. A failed
        # shared commit must not be advertised as successful startup.
        if self._shared_sync.error is not None:
            raise self._shared_sync.error
        if not self._shared_sync.initialized:
            raise RuntimeError("No committed Matrix response on initial sync")

    async def _absorb_sync(self, client, sync_data, *, initial=False):
        shared = getattr(self, "_shared_sync", None)
        if shared is None:
            return await super()._absorb_sync(client, sync_data, initial=initial)
        # The Worker refreshes its environment from runtime.yaml without
        # restarting the Matrix adapter. Apply both grants and revocations.
        if "MATRIX_GROUP_ALLOW_FROM" in os.environ:
            self._dual_allow = DualAllowList.from_env()
        native = super()._absorb_sync
        cursor = await shared.absorb(sync_data, lambda data: native(client, data, initial=initial))
        if initial:
            # The gateway bounds transport connect to 30s. Its managed sync loop
            # owns startup recovery and history, and cancels them on disconnect.
            shared.poll_immediately = True
            return cursor
        pending = getattr(self, "_pending_matrix", None)
        startup = pending is not None and not self._pending_matrix_ready
        if startup:
            from hermes_matrix.message_execution import native_gateway_restoring
            # PendingInputs cannot dispatch during SDK restore. The batch is
            # durable, but the handoff scan is not complete until we can drain.
            shared.waiting_for_gateway = native_gateway_restoring(self)
            if shared.waiting_for_gateway:
                return cursor
        if pending is not None:
            await self._recover_tasks()
        if startup:
            await pending.drain()
            from worker_handoff import recovery_scanned
            recovery_scanned()
            await self._report_connected()
            self._pending_matrix_ready = True
        if shared.history_pending:
            from hermes_matrix.sync_history import recover_history
            for room_id, failure in (await recover_history(shared)).items():
                logger.warning("Matrix history pending in %s: %s", room_id, failure)
        if pending is not None:
            from hermes_matrix.public_tasks import retain_confirmed_handoffs
            try:
                await asyncio.to_thread(retain_confirmed_handoffs)
            except Exception:
                logger.exception("Confirmed Task handoffs remain pending")
        if pending is not None and (shared.history_pending or not startup):
            await pending.drain()
        return cursor

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        trace_event("startup.stage", stage="matrix.connect")
        if not is_reconnect:
            await self._load_interrupted()
        try:
            # Native connect can dispatch its initial sync synchronously.
            # Claim before connecting; waiting for a post-connect gate in a
            # message callback would deadlock and advance past that input.
            await self._recover_tasks(claim_only=True)
            ok = await super().connect(is_reconnect=is_reconnect)
        except Exception as exc:
            trace_event("startup.failed", stage="matrix.connect", error_type=type(exc).__name__, error=str(exc)[:4096])
            raise
        if ok and self._client is not None:
            self._wrap_send_message_event()
            if getattr(self, "_interrupted", {}) and not self._resume_task:
                self._resume_task = asyncio.create_task(self._resume_direct())
            if self._room_context is None and os.getenv("MATRIX_ACCESS_TOKEN"):
                from hermes_matrix.chat_context import RoomContext
                context = RoomContext(self)
                try:
                    context.listen()
                except (OSError, ImportError):
                    logger.warning("Room context service unavailable", exc_info=True)
                else:
                    self._room_context = context
            if getattr(self, "_shared_sync", None) is None:
                await self._recover_tasks()
                await self._report_connected()
        else:
            trace_event("startup.failed", stage="matrix.connect", error="Native Matrix adapter did not connect")
        return ok

    async def disconnect(self):
        if self._resume_task:
            self._resume_task.cancel()
            await asyncio.gather(self._resume_task, return_exceptions=True)
            self._resume_task = None
        if self._room_context:
            await self._room_context.close()
            self._room_context = None
        return await super().disconnect()

    async def _report_connected(self):
        trace_event("runtime.ready", evidence="native_matrix_connect")
        if os.getenv("AGENTTEAMS_CONTROLLER_URL"):
            reporter = await asyncio.create_subprocess_exec(
                "agt", "worker", "report-ready", "--name",
                os.getenv("AGENTTEAMS_WORKER_CR_NAME") or os.environ["AGENTTEAMS_WORKER_NAME"],
            )
            if await reporter.wait() != 0:
                logger.warning("Controller readiness report failed after Matrix connected")

    def _is_sender_authorized(self, user_id: str, *args, **kwargs):
        if os.getenv("AGENTTEAMS_AGENT_ROLE") == "manager":
            return user_id in DualAllowList.from_env().group_combined_allow
        return super()._is_sender_authorized(user_id, *args, **kwargs)

    def _wrap_send_message_event(self) -> None:
        """Inject MSC3952 ``m.mentions`` into every outgoing Matrix event."""
        if self._client is None:
            return
        if getattr(self._client, "_agentteams_mentions_wrapped", False):
            return

        original = self._client.send_message_event

        async def wrapped(
            client: Any,
            room_id: Any,
            event_type: Any,
            content: Any,
            *args: Any,
            **kwargs: Any,
        ) -> Any:
            if isinstance(content, dict):
                from hermes_matrix.progress import current_progress
                display = current_progress.get()
                if display:
                    content['org.agentteams.run_id'] = display.run_id
                    if isinstance(content.get('m.new_content'), dict):
                        content['m.new_content']['org.agentteams.run_id'] = display.run_id
                    for payload in (content, content.get('m.new_content')):
                        if (display.supplement_id and isinstance(payload, dict) and payload.get('msgtype') == 'm.text'
                                and 'org.agentteams.run' not in payload):
                            payload['org.agentteams.run'] = {'version': '1', 'run_id': display.run_id,
                                                           'supplement_event_id': display.supplement_id}
                if _coordination_turn.get() == "assistant_digest" and "org.agentteams.approval" not in content:
                    return None
                apply_outbound_mentions(content, self_user_id=self._user_id)
                if _coordination_turn.get() == "task_persist":
                    if not _public_inspection_reply.get() and "org.agentteams.approval" not in content:
                        return None
                    content.pop("m.relates_to", None)
                elif _coordination_turn.get():
                    content["org.agentteams.progress_only"] = True
                    content["m.mentions"] = {"user_ids": []}
                    if isinstance(content.get("m.new_content"), dict):
                        content["m.new_content"]["org.agentteams.progress_only"] = True
                        content["m.new_content"]["m.mentions"] = {"user_ids": []}
                if (_coordination_turn.get() == "main_task_ready" and display and content.get("msgtype") == "m.text"
                        and content.get("body") and "org.agentteams.approval" not in content):
                    from hermes_matrix.public_tasks import current_turn
                    turn = current_turn.get()
                    if turn and turn.phase_complete:
                        content["org.agentteams.run"] = {"run_id": display.run_id,
                            "blocks": [{"type": "text", "text": content["body"]}]}
                        # The gateway uses the wake as a private session key. Publish the
                        # final report in the Task timeline as a reply to the actual handoff.
                        relation = content.get("m.relates_to") or {}
                        if relation.get("rel_type") == "m.thread" and relation.get("event_id") == turn.context["sourceEvent"]:
                            content["m.relates_to"] = {"m.in_reply_to": {"event_id": relation["event_id"]}}
                if self._session_receipts and str(event_type) == "m.room.message":
                    request = lambda *args: matrix_request(*credentials(self._session_receipts.workspace))(*args)
                    content = await asyncio.to_thread(capture_audience, request, str(room_id), content)
            try:
                result = await original(room_id, event_type, content, *args, **kwargs)
            except Exception as exc:
                trace_event("message.send_failed", room_id=str(room_id), error_type=type(exc).__name__, error=str(exc)[:4096])
                raise
            trace_event("message.sent", room_id=str(room_id), event_id=str(result), message_type=str(event_type))
            run = self._direct_runs.get(str(room_id))
            if run and str(event_type) == "m.room.message":
                serialized = content if isinstance(content, dict) else content.serialize()
                if serialized.get("msgtype") == "m.text":
                    relation = serialized.get("m.relates_to", {})
                    run["message_id"] = relation.get("event_id") if relation.get("rel_type") == "m.replace" else str(result)
            return result

        self._client.send_message_event = types.MethodType(wrapped, self._client)
        self._client._agentteams_mentions_wrapped = True  # type: ignore[attr-defined]
        logger.debug("Matrix: wrapped send_message_event for outbound mentions")

    async def _resolve_message_context(
        self,
        room_id: str,
        sender: str,
        event_id: str,
        body: str,
        source_content: dict,
        relates_to: dict,
        mention_claimed: bool = False,
        voice_gate: Any = None,
    ) -> Optional[tuple]:
        """Apply AgentTeams allow/history policy around native mention gating."""
        if os.getenv("AGENTTEAMS_AGENT_ROLE") == "manager":
            self._dual_allow = DualAllowList.from_env()
        is_dm = await self._is_dm_room(room_id)
        from hermes_matrix.assistant_topics import admission
        private = await admission(room_id, str(self._user_id), sender) if is_dm else "ordinary"
        if private == "deny":
            return None
        if not self._dual_allow.permits(sender, is_dm=is_dm):
            return None

        media = source_content.get("msgtype") in {"m.image", "m.file"}
        if not media and await self._dashboard_approvals.answer(room_id, sender, body,
                content=source_content, agent_id=self._user_id,
                before_answer=lambda: self._accept_matrix_input(room_id, sender, event_id, source_content, "control")):
            return None

        ctx = await super()._resolve_message_context(
            room_id,
            sender,
            event_id,
            body,
            source_content,
            relates_to,
            mention_claimed=mention_claimed,
            voice_gate=voice_gate,
        )
        if ctx is None:
            if not is_dm and getattr(self, "_shared_sync", None) is not None:
                from leader_room_input import managed_leader_room_input

                raw = {"type": "m.room.message", "sender": sender, "content": source_content}
                if await asyncio.to_thread(managed_leader_room_input, room_id, raw, str(self._user_id)):
                    await self._accept_matrix_input(room_id, sender, event_id, source_content, "message", leader_intake=True)
                    return None
            if not is_dm:
                await self._accept_matrix_input(room_id, sender, event_id, source_content, "context")
                display = await self._get_display_name(room_id, sender)
                history_body = _describe_dropped_media(source_content, body)
                self._history.record(room_id, display, history_body, event_id)
            return None

        command = not media and _is_commandish(body)
        intent = "control" if (command or "com.agentteams.control" in source_content) else "message"
        key = await self._accept_matrix_input(room_id, sender, event_id, source_content, intent)
        if key:
            # Core retains task answers as context even when the decision was refused.
            # Neither outcome should trigger a second turn in the native gateway.
            from runtime_hitl import attention_answer
            if attention_answer(source_content):
                return None

        trace_event("message.received", room_id=room_id, event_id=event_id, sender=sender)
        body, is_dm, chat_type, thread_id, display_name, source = ctx
        if is_dm:
            return body, is_dm, chat_type, thread_id, display_name, source

        if command:
            # Match copaw: slash commands do not receive a history prefix and
            # should clear any accumulated unmentioned context.
            self._history.clear(room_id)
            return body, is_dm, chat_type, thread_id, display_name, source

        body = f"{display_name}: {body}"
        history_ids = self._history.event_ids(room_id)
        history_prefix = self._history.drain(room_id)
        if history_prefix:
            body = history_prefix + body
            if self._session_receipts:
                await asyncio.to_thread(self._session_receipts.link, room_id, event_id, history_ids)
        return body, is_dm, chat_type, thread_id, display_name, source

    def _background_read_receipt(self, room_id, event_id):
        from task_recovery import enabled
        if not enabled():
            return super()._background_read_receipt(room_id, event_id)
        # Native mention gating precedes input admission and persistence.
        # Managed reads come from actual persisted SDK rows, never this gate.

    async def restore_media(self, event, content):
        """Rehydrate an already admitted Matrix event without replaying the live ingress hooks."""
        from task_recovery import RecoveryConflict

        kind = content["msgtype"]
        body = content.get("body") or ""
        if (content.get("m.relates_to") or {}).get("m.in_reply_to"):
            from plugins.platforms.matrix.adapter import _strip_reply_fallback
            body = _strip_reply_fallback(body)
        if kind == "m.image" and not self._vision_enabled:
            event.text = f"[User sent an image (current model does not support image input): {body or 'image'}]"
            return

        name = content.get("filename")
        if not isinstance(name, str) or not name:
            name = body
            if kind == "m.image":
                body = _normalize_image_body(body)
        elif body == name:
            body = ""

        # Use only Matrix media and the native authenticated cache, never a model-side URL fallback.
        info = content.get("info") or {}
        encrypted = content.get("file")
        url = (encrypted if encrypted is not None else content).get("url")
        if not isinstance(url, str) or not url.startswith("mxc://") or int(info.get("size") or 0) > self._max_media_bytes:
            raise RecoveryConflict("Invalid Matrix attachment")
        msg_type, mime, voice = self._classify_inbound_media(kind, info.get("mimetype", ""), content)
        path = await self._download_and_cache_media(url, event.message_id, encrypted, msg_type, mime, voice, name)
        if not path or not Path(path).is_file() or Path(path).stat().st_size > self._max_media_bytes:
            raise RecoveryConflict("Matrix attachment unavailable")
        event.text = body
        event.message_type = msg_type
        event.media_urls = [str(path)]
        event.media_types = [mime]
        event.media_text_inlined = [False]

    async def _handle_media_message(
        self,
        room_id: str,
        sender: str,
        event_id: str,
        event_ts: float,
        source_content: Dict[str, Any],
        relates_to: Dict[str, Any],
        msgtype: str,
        mention_claimed: bool = False,
    ) -> None:
        """Downgrade images to text when the active model lacks vision."""
        if msgtype == "m.image" and not self._vision_enabled and "com.agentteams.control" not in source_content:
            body = source_content.get("body", "") or ""
            display_body = body or "image"
            placeholder = (
                "[User sent an image (current model does not support image "
                f"input): {display_body}]"
            )
            text_content = dict(source_content)
            text_content["msgtype"] = "m.text"
            text_content["body"] = placeholder

            # Resolve the context exactly once.  The resolved tuple already
            # contains the drained group-history prefix and already emitted the
            # read receipt/thread mark.  Passing it into _build_inbound_event
            # avoids the old downgrade path resolving (and consuming history)
            # a second time through _handle_text_message.
            ctx = await self._resolve_message_context(
                room_id,
                sender,
                event_id,
                placeholder,
                source_content,
                relates_to,
                mention_claimed=mention_claimed,
            )
            if ctx is None:
                return
            msg_event = await self._build_inbound_event(
                room_id,
                sender,
                event_id,
                placeholder,
                text_content,
                relates_to,
                ctx=ctx,
            )
            if msg_event is None:
                return
            if (
                msg_event.message_type == MessageType.TEXT
                and self._text_batch_delay_seconds > 0
            ):
                self._enqueue_text_event(msg_event)
            else:
                await self.handle_message(msg_event)
            return

        name = source_content.get("filename")
        explicit = msgtype in {"m.image", "m.file"} and isinstance(name, str) and bool(name)
        body = source_content.get("body") or ""
        if explicit:
            # Keep the transport filename out of the user instruction.
            if body == name:
                source_content = {**source_content, "body": ""}
        elif msgtype == "m.image":
            source_content = {**source_content, "body": _normalize_image_body(body)}

        # The native cache hook receives only body. Bind the filename to this
        # event and async task without changing the text used for mention gating.
        token = _media_filename.set((event_id, name) if explicit else None)
        try:
            await super()._handle_media_message(
                room_id, sender, event_id, event_ts, source_content, relates_to, msgtype,
                mention_claimed=mention_claimed,
            )
        finally:
            _media_filename.reset(token)

    async def _download_and_cache_media(
        self, url, event_id, encrypted_file, msg_type, media_type, is_voice_message, body,
    ):
        bound = _media_filename.get()
        if bound and bound[0] == event_id:
            body = bound[1]
        return await super()._download_and_cache_media(
            url, event_id, encrypted_file, msg_type, media_type, is_voice_message, body,
        )

    async def _build_inbound_event(
        self, room_id, sender, event_id, body, source_content, relates_to, ctx=None, **extra,
    ):
        event = await super()._build_inbound_event(
            room_id, sender, event_id, body, source_content, relates_to, ctx=ctx, **extra,
        )
        # Matrix caches documents. Without this flag the SDK tells the model
        # that text files are inline, even when only the local path is present.
        if event is not None and extra.get("media_msgtype") == "m.file" and getattr(event, "media_urls", None):
            event.media_text_inlined = [False] * len(event.media_urls)
        # A distinct filename is stronger evidence than the SDK's filename
        # heuristic. Preserve the admitted caption, never a quoted reply prefix.
        name = source_content.get("filename")
        if (event is not None and ctx and extra.get("media_msgtype") in {"m.image", "m.file"}
                and isinstance(name, str) and name and body != name and not event.text):
            caption = ctx[0]
            if relates_to.get("m.in_reply_to"):
                from plugins.platforms.matrix.adapter import _strip_reply_fallback
                caption = _strip_reply_fallback(caption)
            event.text = caption
        return event
