"""Known unsupported plaintext-mode input may advance only with a durable audit."""
import asyncio
from types import SimpleNamespace
from unittest import IsolatedAsyncioTestCase, main
from unittest.mock import AsyncMock, Mock, patch

from hermes_matrix.sync_state import NativeSync
from task_recovery import RecoveryConflict, RecoveryUnavailable


class IntakeQuarantineSmoke(IsolatedAsyncioTestCase):
    def sync(self, *, mode="off", crypto=None, supported=True):
        native = object.__new__(NativeSync)
        native.matrix = Mock()
        native.matrix.load.return_value = {"state": {"rooms": {}}}
        native.matrix.sync.return_value = native.matrix.load.return_value
        native.adapter = SimpleNamespace(_e2ee_mode=mode)
        native.client = SimpleNamespace(crypto=crypto, sync_store=SimpleNamespace(put_next_batch=AsyncMock()))
        native.intake_quarantine = supported
        native.prompt_inputs = None
        native.consumer = {"token": "before"}
        native.initialized = False
        native.response = {"next_batch": "after", "rooms": {"invite": {"!new:test": {}}, "join": {
            "!bad:test": {"timeline": {"events": [{
                "event_id": "$unreadable", "sender": "@user:test",
                "type": "m.room.encrypted", "content": {"ciphertext": "not-in-marker"},
            }], "limited": True, "prev_batch": "unchanged-anchor"}}}}}
        return native

    async def test_known_unsupported_requires_committing_only_the_fingerprint(self):
        native = self.sync()
        dispatch = AsyncMock()
        self.assertEqual(await native.absorb(native.response, dispatch), "after")
        delivered = dispatch.await_args.args[0]
        self.assertIn("!new:test", delivered["rooms"]["invite"])
        self.assertEqual(delivered["rooms"]["join"]["!bad:test"]["timeline"]["events"], [])
        args = native.matrix.sync.call_args
        self.assertEqual(args.args[2:], ("after", [{
            "room_id": "!bad:test", "inputs": [], "limited": True, "prev_batch": "unchanged-anchor",
        }]))
        mark, = args.kwargs["quarantine"]
        self.assertEqual(set(mark), {"room_id", "event_id", "reason", "digest"})
        self.assertEqual(mark["reason"], "unsupported_encrypted_event")
        self.assertEqual(mark["event_id"], "$unreadable")
        self.assertEqual(len(mark["digest"]), 64)
        native.client.sync_store.put_next_batch.assert_awaited_once_with("after")

    async def test_optional_required_unknown_crypto_present_and_old_controller_fail_closed(self):
        async def decoder_did_not_deliver(awaitable, timeout):
            self.assertEqual(timeout, 30)
            awaitable.cancel()
            await asyncio.gather(awaitable, return_exceptions=True)
            raise TimeoutError
        for config in ({"mode": "optional"}, {"mode": "required"}, {"mode": None},
                       {"crypto": object()}, {"supported": False}):
            with self.subTest(config=config):
                native = self.sync(**config)
                dispatch = AsyncMock()
                with patch("hermes_matrix.sync_state.asyncio.wait_for", new=decoder_did_not_deliver):
                    with self.assertRaises(TimeoutError):
                        await native.absorb(native.response, dispatch)
                self.assertEqual(len(dispatch.await_args.args[0]["rooms"]["join"]["!bad:test"]["timeline"]["events"]), 1)
                native.matrix.sync.assert_not_called()
                native.client.sync_store.put_next_batch.assert_not_awaited()

    async def test_unidentified_or_uncommitted_evidence_cannot_ack(self):
        unidentified = self.sync()
        del unidentified.response["rooms"]["join"]["!bad:test"]["timeline"]["events"][0]["event_id"]
        with self.assertRaises(RecoveryConflict):
            await unidentified.absorb(unidentified.response, AsyncMock())
        unidentified.matrix.sync.assert_not_called()
        unidentified.client.sync_store.put_next_batch.assert_not_awaited()

        native = self.sync()
        native.matrix.sync.side_effect = RecoveryUnavailable("audit write failed")
        with self.assertRaises(RecoveryUnavailable):
            await native.absorb(native.response, AsyncMock())
        native.client.sync_store.put_next_batch.assert_not_awaited()
        self.assertFalse(native.initialized)


if __name__ == "__main__":
    main()
