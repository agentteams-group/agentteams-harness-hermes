"""Use Hermes' own /context resolver and /compress on the gateway event loop."""
import asyncio
import os
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from types import SimpleNamespace


class RoomContext:
    def __init__(self, adapter):
        self.adapter = adapter
        self.jobs = {}
        self.started = set()
        self.retired = set()
        self.admitting = set()
        self.failed = {}

    def busy(self, runner, key):
        return runner._is_session_running(key) or key in self.adapter._active_sessions

    def lookup(self, runner, room):
        matches = [e for e in runner.session_store.list_sessions()
                   if e.origin and e.origin.platform.value == "matrix" and e.origin.chat_id == room
                   and not e.origin.thread_id and not e.suspended and not e.expiry_finalized]
        if len(matches) != 1:
            return None
        entry = matches[0]
        if runner._session_key_for_source(entry.origin) == entry.session_key:
            return entry

    async def request(self, room, action):
        runner = getattr(self.adapter._message_handler, "__self__", None)
        if action == "purge":
            from .assistant_topics import purge
            if (runner is None or room in getattr(self.adapter, "_direct_runs", {})
                    or room in getattr(self.adapter, "_task_runs", {})
                    or any(r == room for r, _ in self.admitting)):
                return {"purged": False}
            result = purge(self, runner, room)
            if result["purged"]:
                self.retired.add(room)
            return result
        entry = self.lookup(runner, room) if runner else None
        if not entry:
            return {"status": "unavailable"}
        key, sid = entry.session_key, entry.session_id
        agent = runner._resident_agent_for(key)
        compressor = getattr(agent, "context_compressor", None)
        used, window, _, _ = await runner._resolve_context_figures(agent, compressor, entry, entry.origin)
        if self.lookup(runner, room) is not entry or entry.session_id != sid:
            return {"status": "unavailable"}
        # A managed Matrix delivery binds an execution checkpoint to its native
        # transcript digest. Never rewrite that cache out of band.
        readonly = getattr(self.adapter, "_shared_sync", None) is not None
        busy = self.busy(runner, key)
        if action == "cancel" and key in self.jobs and key not in self.started:
            self.jobs.pop(key).cancel()
        if action == "compact" and key not in self.jobs and not readonly and used > 0 and window > 0:
            self.failed.pop(key, None)
            self.jobs[key] = asyncio.create_task(self.optimize(runner, room, key, sid))
        if key in self.jobs:
            status = "compacting" if key in self.started or not busy else "queued"
        elif busy:
            status = "busy"
        elif self.failed.get(key) == sid:
            status = "failed"
        else:
            status = "ready" if used > 0 and window > 0 else "unavailable"
        result = {"status": status}
        if used >= 0 and window > 0:
            result.update(used_tokens=used, window_tokens=window)
        if readonly:
            result["read_only"] = True
        return result

    async def optimize(self, runner, room, key, sid):
        try:
            while self.busy(runner, key):
                await asyncio.sleep(.25)
            entry = self.lookup(runner, room)
            if not entry or (entry.session_key, entry.session_id) != (key, sid):
                return
            self.started.add(key)
            await runner._handle_compress_command(SimpleNamespace(source=entry.origin, get_command_args=lambda: ""))
            # Hermes can return normally on insufficient history. Only an
            # actual rotation or an in-place usage reset indicates a commit.
            if entry.session_id == sid and entry.last_prompt_tokens:
                self.failed[key] = sid
        except Exception:
            self.failed[key] = sid
        finally:
            if self.jobs.get(key) is asyncio.current_task():
                self.started.discard(key)
                del self.jobs[key]

    async def before_run(self, key):
        if key in self.started:
            await asyncio.shield(self.jobs[key])

    def listen(self):
        from chat_context_http import context_handler
        loop = asyncio.get_running_loop()

        def request(room, action):
            future = asyncio.run_coroutine_threadsafe(self.request(room, action), loop)
            try:
                return future.result(timeout=5)
            except TimeoutError:
                future.cancel()
                raise

        class Base(BaseHTTPRequestHandler):
            def do_GET(self):
                self.send_error(404)

            def log_message(self, *args):
                pass

        # Preserve existing usage and compaction on older shared transports.
        import inspect
        opts = {"allow_topic_purge": True} if "allow_topic_purge" in inspect.signature(context_handler).parameters else {}
        handler = context_handler(Base, lambda: os.getenv("MATRIX_ACCESS_TOKEN"), request, **opts)
        self.server = ThreadingHTTPServer(("0.0.0.0", int(os.getenv("AGENTTEAMS_CONSOLE_PORT", "8088"))), handler)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    async def close(self):
        await asyncio.to_thread(self.server.shutdown)
        self.server.server_close()
        for key, job in self.jobs.items():
            if key not in self.started:
                job.cancel()
        await asyncio.gather(*self.jobs.values(), return_exceptions=True)
