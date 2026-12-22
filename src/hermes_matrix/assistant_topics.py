"""Authorize private assistant rooms against immutable Matrix creator and live metadata."""
import asyncio
import os
from urllib.parse import quote


def classify(events, agent, sender, role):
    state = {e["type"]: e for e in events if e.get("state_key") == "" and e.get("type")}
    meta = state.get("room.meta", {})
    data = meta.get("content") or {}
    kind = data.get("roomKind")
    if kind != "assistant_topic" and not (kind == "direct_room" and role == "manager" and data.get("managerName")):
        return "ordinary"
    if meta.get("sender") != agent or state.get("m.room.create", {}).get("sender") != agent:
        return "deny"
    if kind == "assistant_topic":
        if data.get("assistantId") != agent or not data.get("conversationId"):
            return "deny"
        owner = data.get("ownerId")
    else:
        if (data.get("manager") or {}).get("userId") != agent:
            return "deny"
        owner = (data.get("admin") or {}).get("userId")
    if not sender or not sender.startswith("@") or owner != sender or sender == agent:
        return "deny"
    return "manager" if role == "manager" else "leader" if role in ("leader", "team_leader") else "deny"


async def admission(room, agent, sender):
    if not os.getenv("TEAMHARNESS_RUNTIME_CONFIG"):
        return "ordinary"
    from group_matrix import GroupRun, _config
    member = (await asyncio.to_thread(_config)).get("member") or {}
    if room == member.get("personalRoomId"):
        return "ordinary"
    state = await asyncio.to_thread(GroupRun._matrix_request, "GET",
                                    "/_matrix/client/v3/rooms/" + quote(room, safe="") + "/state")
    return classify(state, agent, sender, member.get("role"))


MANAGER_CONTEXT = ("Verified private Manager conversation. For credential setup use gateway-management in "
                   "this room with the Matrix sender as recipient. The Controller verifies admin/L1 access.\n")


def record_session(store, room, entry):
    """A new managed event can rotate a native session before room deletion."""
    import hashlib
    import json
    directory = store.sessions_dir / "assistant-topics"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / hashlib.sha256(room.encode()).hexdigest()
    with path.open("a", encoding="utf8") as f:
        f.write(json.dumps([entry.session_key, entry.session_id]) + "\n")


def purge(context, runner, room):
    import hashlib
    import json
    store = runner.session_store
    entries = store.list_sessions()
    owned = {(e.session_key, e.session_id) for e in entries
             if e.origin and e.origin.platform.value == "matrix" and e.origin.chat_id == room}
    path = store.sessions_dir / "assistant-topics" / hashlib.sha256(room.encode()).hexdigest()
    if path.exists():
        owned.update(tuple(json.loads(line)) for line in path.read_text().splitlines())
    for key, sid in owned:
        if key in context.jobs or context.busy(runner, key):
            return {"purged": False}
        for entry in entries:
            if entry.session_key == key or entry.session_id == sid:
                if not entry.origin or entry.origin.platform.value != "matrix" or entry.origin.chat_id != room:
                    return {"purged": False}
    for key, sid in sorted(owned):
        db = store._db_for_key(key)
        if db is None:
            return {"purged": False}
        runner._evict_cached_agent(key)
        if db.get_session(sid) and not db.delete_session(sid, sessions_dir=store.sessions_dir,
                exclude_active_write_guards=True, include_compression_chain=True):
            return {"purged": False}
        store.remove_by_session_id(sid)
        context.failed.pop(key, None)
    path.unlink(missing_ok=True)
    return {"purged": True}
