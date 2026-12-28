"""Commit admitted timeline inputs in Matrix order before releasing native work."""
import asyncio
from contextvars import ContextVar
import os
import logging
from pathlib import Path

from mautrix.client.syncer import SyncStream
from mautrix.types import EventType
from task_coordination import requires_room_history
from task_recovery import RecoveryConflict
from worker_matrix_history import history_blocking
from worker_matrix_raw import intake_quarantine_entry
from worker_matrix_state import WorkerMatrix, display_only_progress, matrix_event_key
from runtime_control import GROUP_CONTROL_EVENT
from hermes_matrix.message_execution import native_gateway_restoring


_decoding = ContextVar("hermes_sync_decoding", default=None)
_admission = ContextVar("hermes_sync_admission", default=None)
# Matrix sync timeouts are milliseconds. Keep receiving events while the
# native gateway restores sessions, without delaying recovery a full long poll.
_STARTUP_SYNC_MAX_MS = 1000
_TIMELINE = SyncStream.JOINED_ROOM | SyncStream.TIMELINE
logger = logging.getLogger(__name__)


class Admission:
    """The native policy pauses at its existing acceptance point until the batch commits."""

    def __init__(self, cached=None):
        self.cached = cached
        self.ready = asyncio.Event()
        self.release = asyncio.Event()
        self.item = self.error = None

    async def retain(self, matrix, room, event_id, source, intent, task_id, *, leader_intake=False):
        options = {"leader_intake": True} if leader_intake else {}
        if self.cached:
            options["cached"] = self.cached
        self.item = await asyncio.to_thread(matrix.prepare_input, room, event_id, source, intent, task_id=task_id, **options)
        self.ready.set()
        await self.release.wait()
        return matrix_event_key(room, event_id)


def current_admission():
    return _admission.get()


def forget_failed_input(adapter, event_id):
    adapter._processed_events_set.discard(event_id)
    if event_id in adapter._processed_events:
        adapter._processed_events.remove(event_id)


def replay_input(prior, room, event):
    """Resubmit native source bytes; Controller checks the retained digest."""
    event_id = str(event.event_id)
    if prior["room_id"] != room or prior["event_id"] != event_id:
        raise RecoveryConflict("Retained Matrix input does not match its source")
    item = {k: prior[k] for k in ("room_id", "event_id", "input", "intent", "work") if k in prior}
    if prior["input"].get("content") is not None:
        return item
    # A completed input can be compacted while keeping execution metadata
    # and the room anchor. The compact record is not an ingest payload.
    if not prior.get("retired_content_sha256") or event.type != EventType.ROOM_MESSAGE:
        raise RecoveryConflict("Retained Matrix source cannot be replayed safely")
    content = event.content.serialize() if hasattr(event.content, "serialize") else None
    if not isinstance(content, dict):
        raise RecoveryConflict("Decoded Matrix source is unavailable for replay")
    item["input"] = {"sender": str(event.sender), "type": str(event.type),
                     "origin_server_ts": int(event.timestamp or 0), "content": content}
    return item


class NativeSync:
    def __init__(self, adapter, client):
        self.adapter, self.client = adapter, client
        self.matrix = WorkerMatrix("hermes", device_delivery=True)
        self.response = self.consumer = self.error = None
        self.initialized = False
        self.poll_immediately = False
        self.waiting_for_gateway = False
        self.history_pending = False
        self.group_control_recovery = False
        self.intake_quarantine = False
        self.dispatch_event = self.client.dispatch_event
        self.prompt_inputs = None
        from hermes_matrix.prompt_origin import SIGNER_ENV
        if os.getenv(SIGNER_ENV):
            from agentteams_prompt_origin import PromptInputs
            self.prompt_inputs = PromptInputs()

    def install(self):
        native_sync = self.client.sync

        async def sync(*args, **kwargs):
            self.error = self.response = None
            try:
                snapshot = await asyncio.to_thread(self.matrix.load)
                self.group_control_recovery = snapshot.get("group_control_recovery") is True
                self.intake_quarantine = snapshot.get("intake_quarantine") == 1
                self.consumer = self.matrix.consumer(snapshot, account=str(self.client.mxid),
                    device=str(self.client.device_id or ""), format="mautrix/sync-v3")
                kwargs["since"] = self.consumer["token"] or None
                if self.poll_immediately:
                    kwargs["timeout"] = 0
                elif self.waiting_for_gateway:
                    kwargs["timeout"] = (min(kwargs.get("timeout", _STARTUP_SYNC_MAX_MS), _STARTUP_SYNC_MAX_MS)
                                         if native_gateway_restoring(self.adapter) else 0)
                self.response = await native_sync(*args, **kwargs)
                self.poll_immediately = False
                return self.response
            except Exception as error:
                self.error = error
                raise

        def capture(event, source):
            # mautrix redispatches the clear event from its background decryptor.
            # Capture any decoded type, including reactions, under the raw ID.
            batch = _decoding.get()
            if batch is not None and event is not None and source == _TIMELINE and event.type != EventType.ROOM_ENCRYPTED:
                slot = batch.get((str(event.room_id), str(event.event_id)))
                if slot is not None:
                    if not slot.done():
                        slot.set_result((event, source))
                    return []
            return self.dispatch_event(event, source)

        self.client.sync = sync
        self.client.dispatch_event = capture

    async def absorb(self, data, dispatch):
        if data is not self.response or self.consumer is None:
            raise RecoveryConflict("Sync response has no matching shared cursor")
        quarantine = {}
        rooms = data.get("rooms", {}).get("join", {})
        clean = data
        if (self.intake_quarantine and getattr(self.adapter, "_e2ee_mode", None) == "off"
                and getattr(self.client, "crypto", None) is None):
            permitted_rooms = {}
            for room, entry in rooms.items():
                timeline = entry.get("timeline")
                if timeline is None:
                    permitted_rooms[room] = entry
                    continue
                permitted = []
                for raw in timeline.get("events", []):
                    if raw.get("type") != "m.room.encrypted":
                        permitted.append(raw)
                        continue
                    if raw.get("room_id", room) != room:
                        raise RecoveryConflict("Matrix returned an event for a different room")
                    marker = intake_quarantine_entry(room, raw, "unsupported_encrypted_event")
                    key = (room, marker["event_id"])
                    if key in quarantine and quarantine[key] != marker:
                        raise RecoveryConflict("Conflicting unsupported Matrix evidence")
                    quarantine[key] = marker
                permitted_rooms[room] = {**entry, "timeline": {**timeline, "events": permitted}}
            if quarantine:
                rooms = permitted_rooms
                clean = {**data, "rooms": {**data["rooms"], "join": rooms}}
        futures = {(room, raw["event_id"]): asyncio.get_running_loop().create_future()
            for room, entry in rooms.items() for raw in entry.get("timeline", {}).get("events", [])
            if raw.get("type") in {"m.room.message", "m.room.encrypted", "m.reaction", "org.agentteams.coordination"}}
        held = []
        committed = False
        try:
            # Let the SDK process state, invites and queued encryption keys.
            # Withhold its early put_next_batch and capture decoded timeline work.
            decoding = _decoding.set(futures)
            try:
                await dispatch({key: value for key, value in clean.items() if key != "next_batch"})
                if futures:
                    await asyncio.wait_for(asyncio.gather(*futures.values()), timeout=30)
            finally:
                _decoding.reset(decoding)

            snapshot = await asyncio.to_thread(self.matrix.load)
            timelines = []
            deferred = []
            for room, entry in rooms.items():
                if "timeline" not in entry:
                    continue
                timeline = entry["timeline"]
                inputs = []
                cached = {}
                if snapshot.get("input_batch") is True:
                    keys = [matrix_event_key(room, raw["event_id"]) for raw in timeline.get("events", [])
                            if raw.get("type") in {"m.room.message", "m.room.encrypted", "org.agentteams.coordination"}
                            and not display_only_progress(raw)]
                    cached = await asyncio.to_thread(self.matrix.read_batch, keys)
                for raw in timeline.get("events", []):
                    if raw.get("type") == GROUP_CONTROL_EVENT:
                        item = await self.prepare_group(room, raw)
                        if item:
                            inputs.append(item)
                        continue
                    if display_only_progress(raw):
                        continue
                    slot = futures.get((room, raw["event_id"]))
                    if slot is None:
                        continue
                    event, source = slot.result()
                    control = str(event.type) == "org.agentteams.coordination"
                    if event.type != EventType.ROOM_MESSAGE and not control:
                        deferred.append((event, source))
                        continue
                    key = matrix_event_key(room, str(event.event_id))
                    prior = cached[key] if key in cached else await asyncio.to_thread(self.matrix.input, key)
                    if prior and (key in snapshot["state"]["pending"] or prior.get("execution") or prior.get("native_commit") or prior.get("retired_content_sha256")):
                        # Already indexed work is recovered from shared state. A
                        # put-before-CAS orphan alone is not evidence of admission.
                        inputs.append(replay_input(prior, room, event))
                        continue
                    admission = Admission(cached)
                    scope = _admission.set(admission)
                    try:
                        tasks = ([asyncio.create_task(self.adapter._on_room_message(event))] if control
                                 else self.dispatch_event(event, source))
                        if not tasks:
                            raise RecoveryConflict("Native message handler unavailable")
                        dispatched = asyncio.gather(*tasks)
                        held.append((str(event.event_id), room, admission, dispatched))
                        # A plugin middleware can consume an event before our
                        # callback. Its dispatcher then finishes without admission.
                        dispatched.add_done_callback(lambda _, a=admission: a.ready.set())
                        await admission.ready.wait()
                        if admission.error:
                            raise admission.error
                        if admission.item:
                            inputs.append(admission.item)
                    finally:
                        _admission.reset(scope)
                timelines.append({"room_id": room, "inputs": inputs, "limited": bool(timeline.get("limited")),
                    "prev_batch": timeline.get("prev_batch")})
            saved = await asyncio.to_thread(self.matrix.sync, snapshot, self.consumer, data.get("next_batch"), timelines,
                                            **({"quarantine": list(quarantine.values())} if quarantine else {}))
            committed = True
            for room, _ in quarantine:
                logger.warning("Matrix input quarantined in %s: unsupported_encrypted_event", room)
            if self.prompt_inputs:
                import yaml
                runtime = yaml.safe_load(Path(os.environ["TEAMHARNESS_RUNTIME_CONFIG"]).read_text())
                room = (runtime.get("team") or {}).get("teamRoomId")
                if room and runtime["member"].get("role") == "team_leader":
                    self.prompt_inputs.observe(self.consumer["token"], clean, room)
            for event_id, room, admission, dispatched in held:
                try:
                    if admission.item and (
                        native_gateway_restoring(self.adapter)
                        or (history_blocking(saved, room, admission.item)
                            and await asyncio.to_thread(requires_room_history, admission.item, str(self.adapter._user_id)))
                    ):
                        # Recover the durable input when the startup gate or history gap clears.
                        dispatched.cancel()
                        await asyncio.gather(dispatched, return_exceptions=True)
                        forget_failed_input(self.adapter, event_id)
                    else:
                        admission.release.set()
                        await dispatched
                        if admission.error:
                            raise admission.error
                except Exception as error:
                    # The batch has committed. Leave only this event pending
                    # and let other rooms release their already-durable work.
                    dispatched.cancel()
                    await asyncio.gather(dispatched, return_exceptions=True)
                    forget_failed_input(self.adapter, event_id)
                    logger.warning("Committed Matrix work pending in %s: %s", room, type(error).__name__)
            for event, source in deferred:
                await asyncio.gather(*self.dispatch_event(event, source))
            await self.client.sync_store.put_next_batch(data["next_batch"])
            self.initialized = True
            self.history_pending = any(history_blocking(saved, room) for room in saved["state"]["rooms"])
            return data["next_batch"]
        except BaseException as error:
            self.error = error
            for event_id, _, _, dispatched in held:
                if not dispatched.done():
                    dispatched.cancel()
                if not committed:
                    forget_failed_input(self.adapter, event_id)
            await asyncio.gather(*(done for _, _, _, done in held), return_exceptions=True)
            raise

    async def prepare_group(self, room, raw):
        prepare = getattr(self.matrix, "prepare_group_input", None)
        return await asyncio.to_thread(prepare, room, str(self.client.mxid), raw) if prepare else None
