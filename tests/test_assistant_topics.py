from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace as Obj
from unittest import TestCase
from unittest.mock import Mock

from hermes_matrix.assistant_topics import classify, purge, record_session


class IdentityTests(TestCase):
    def test_tampered_rooms_are_not_private(self):
        events = [
            dict(type="m.room.create", state_key="", sender="@agent:a"),
            dict(type="room.meta", state_key="", sender="@agent:a",
                 content=dict(roomKind="assistant_topic", ownerId="@a:a", conversationId="t", assistantId="@agent:a")),
        ]
        self.assertEqual(classify(events, "@agent:a", "@a:a", "manager"), "manager")
        self.assertEqual(classify(events, "@agent:a", "@a:a", "team_leader"), "leader")
        self.assertEqual(classify(events, "@agent:a", "@a:a", "worker"), "deny")
        self.assertEqual(classify(events, "@agent:a", "@b:a", "manager"), "deny")
        self.assertEqual(classify(events, "@agent:b", "@a:a", "manager"), "deny")
        for item in events:
            item["sender"] = "@b:a"
            self.assertEqual(classify(events, "@agent:a", "@a:a", "manager"), "deny")
            item["sender"] = "@agent:a"
        self.assertEqual(classify([], "@agent:a", "@a:a", "manager"), "ordinary")


class PurgeTests(TestCase):
    def test_busy_restarted_rotated_and_retried(self):
        with TemporaryDirectory() as tmp:
            def session(key, sid):
                return Obj(origin=Obj(chat_id=key, platform=Obj(value="matrix")), session_key=key, session_id=sid)
            entries = [session("!topic:s", "new"), session("!main:s", "main")]
            db = Mock()
            store = Obj(sessions_dir=Path(tmp), list_sessions=lambda:entries,
                        _db_for_key=lambda k:db,
                        remove_by_session_id=lambda sid:entries.__setitem__(slice(None), [x for x in entries if x.session_id != sid]))
            runner = Obj(session_store=store, _evict_cached_agent=Mock())
            ctx = Obj(jobs={}, busy=Mock(return_value=True), failed={})
            record_session(store, "!topic:s", session("!topic:s", "old"))
            self.assertFalse(purge(ctx, runner, "!topic:s")["purged"])
            db.delete_session.assert_not_called()
            ctx.busy.return_value = False
            for _ in range(2):
                self.assertTrue(purge(ctx, runner, "!topic:s")["purged"])
            self.assertEqual([c.args[0] for c in db.delete_session.call_args_list], ["new", "old"])
            self.assertEqual([x.session_id for x in entries], ["main"])
