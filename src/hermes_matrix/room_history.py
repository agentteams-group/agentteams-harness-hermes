"""Read prior turns through the native Matrix client and shared delivery ledger."""
import asyncio
import json
from urllib.parse import parse_qsl, urlsplit

from mautrix.api import Method
from mautrix.types import BaseMessageEventContentFuncs, Event, EventType
from task_recovery import RecoveryConflict
from worker_matrix_history import HISTORY_PAGE_TIMEOUT_SECONDS
from worker_matrix_raw import raw_room_history, room_history_context


class _HistoryTransport:
    """Keep mautrix and its crypto store on the event loop during synchronous ledger reads."""

    def __init__(self, client, room):
        self.loop = asyncio.get_running_loop()
        self.client = client
        self.room = room

    def request(self, method, path, timeout=HISTORY_PAGE_TIMEOUT_SECONDS):
        if method != "GET":
            raise RecoveryConflict("Read-only Matrix history")
        return asyncio.run_coroutine_threadsafe(
            asyncio.wait_for(self._fetch(path), timeout), self.loop).result()

    async def _fetch(self, path):
        parts = urlsplit(path)
        query = dict(parse_qsl(parts.query))
        if "filter" in query and self.client.crypto:
            query["filter"] = json.dumps({"types": ["m.room.message", "m.room.encrypted"]})
        page = await self.client.api.request(Method.GET, parts.path, query_params=query, retry_count=0)
        for key in ("events_before", "chunk"):
            if key in page:
                return {**page, key: [await self._decode(item) for item in page[key]]}
        return await self._decode(page)

    async def _decode(self, item):
        if item.get("room_id", self.room) != self.room:
            raise RecoveryConflict("Matrix history changed rooms")
        if item.get("type") not in ("m.room.message", "m.room.encrypted") or not item.get("content"):
            return item
        # Match the decoded content retained by NativeSync before comparing its digest.
        event = Event.deserialize({**item, "room_id": self.room})
        if event.type == EventType.ROOM_ENCRYPTED:
            if not self.client.crypto:
                raise RecoveryConflict("Matrix history decryption unavailable")
            event = await self.client.crypto.decrypt_megolm_event(event)
            if (event.room_id != self.room or event.event_id != item["event_id"]
                    or event.sender != item["sender"]):
                raise RecoveryConflict("Decrypted Matrix history changed identity")
        if isinstance(event.content, BaseMessageEventContentFuncs):
            event.content.trim_reply_fallback()
        return {**item, "type": str(event.type), "content": event.content.serialize()}


def _thread(event):
    relation = event["content"].get("m.relates_to") or {}
    return relation.get("event_id") if relation.get("rel_type") == "m.thread" else None


async def prior_turns(adapter, matrix, entry):
    """Rebuild only the currently authorized sender's thread, never other sessions."""
    room = entry["room_id"]
    source = entry["input"]
    account = str(adapter._user_id)

    def admit(candidate_room, earlier):
        return (candidate_room == room and earlier["sender"] == source["sender"]
                and _thread(earlier) == _thread(source))

    rows = await asyncio.to_thread(raw_room_history, _HistoryTransport(adapter._client, room),
                                   matrix, account, room, entry["event_id"], admit)
    return room_history_context(rows[-adapter._history.limit:], account) if rows else ""
