"""HTTP retry behavior when the peer finishes a request and loses the reply."""

import json
import os
import unittest
from contextlib import contextmanager, nullcontext, redirect_stderr
from http.server import BaseHTTPRequestHandler, HTTPServer
from io import StringIO
from threading import Thread
from unittest.mock import patch

from flower import Flower, FlowerError


@contextmanager
def responses(*replies):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            requests.append((self.path, self.rfile.read(int(self.headers["Content-Length"]))))
            reply = replies[len(requests) - 1]
            if reply is None:
                return  # End the connection after consuming the entire request.
            status, headers, body = reply
            self.send_response(status)
            for name, value in headers.items():
                self.send_header(name, value)
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    with HTTPServer(("127.0.0.1", 0), Handler) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": .01})
        thread.start()
        try:
            with (patch.dict(os.environ, FLOWER_URL=f"http://127.0.0.1:{server.server_port}/gateway"),
                  Flower() as client):
                yield client, requests
        finally:
            server.shutdown()
            thread.join()


class Transport(unittest.TestCase):
    def test_mutation_replays_the_same_id_and_payload(self):
        with responses(None, (200, {}, b'{"ok":true,"value":"recorded"}')) as (client, calls):
            args = {"id": "résumé", "command_id": "original"}
            self.assertEqual(client.mutate("mark", args), "recorded")
            first, replay = calls
            self.assertEqual(first, replay)
            self.assertEqual(first[0], "/gateway/v1/mutate")
            payload = json.loads(first[1])
            self.assertTrue(payload["idempotency_key"])
            self.assertEqual(payload["args"], args)

    def test_delivery_transport_replays_the_business_identity(self):
        with responses(None, (200, {}, b'{"ok":true,"value":"recorded"}')) as (client, calls):
            self.assertEqual(client.mark("résumé", "original"), "recorded")
            first, replay = calls
            self.assertEqual(first, replay)
            path, raw = first
            self.assertEqual(path, "/gateway/v1/mutate")
            payload = json.loads(raw)
            self.assertNotIn("idempotency_key", payload)
            self.assertEqual(payload["name"], "mark")
            self.assertEqual(payload["args"], {"id": "résumé", "command_id": "original"})

    def test_lost_poll_does_not_claim_a_second_batch(self):
        with responses(None) as (client, calls):
            with self.assertRaisesRegex(FlowerError, "Connection interrupted"):
                client.poll("delivery_events", "recipient", 2, 30000)
            self.assertEqual(len(calls), 1)

    def test_lost_chained_settlement_does_not_claim_again(self):
        with responses(None) as (client, calls):
            next_claim = {"owner": "recipient", "limit": 12, "lease_ms": 500}
            with self.assertRaisesRegex(FlowerError, "Connection interrupted"):
                client.complete("delivery_events", "job", "token", next_claim=next_claim)
            self.assertEqual(len(calls), 1)
            path, raw = calls[0]
            self.assertEqual(path, "/gateway/v1/queue/complete")
            self.assertEqual(json.loads(raw)["next"], next_claim)

    def test_batch_capability_comes_from_the_current_poll(self):
        old = (200, {}, b'{"ok":true,"items":[]}')
        new = (200, {}, b'{"ok":true,"items":[],"batch_complete":true}')
        with responses(new, old) as (client, calls):
            client.poll("delivery_events", "recipient", 2, 30000)
            self.assertTrue(client.batch_complete)
            client.poll("delivery_events", "recipient", 2, 30000)
            self.assertFalse(client.batch_complete)
            self.assertEqual(len(calls), 2)

    def test_old_forwarder_cannot_reenable_its_missing_batch_route(self):
        advertised = (200, {}, b'{"ok":true,"items":[],"batch_complete":true}')
        with responses(advertised, (404, {}, b""), advertised) as (client, calls):
            client.poll("jobs", "recipient", 2, 30000)
            self.assertTrue(client.batch_complete)
            with self.assertRaisesRegex(FlowerError, "endpoint disappeared"):
                client.complete_batch("jobs", [{"id": "job", "token": "token"}])
            client.close()
            client.poll("jobs", "recipient", 2, 30000)
            self.assertFalse(client.batch_complete)
            self.assertEqual(len(calls), 3)

    def test_ambiguous_batch_outcome_never_replays_the_report(self):
        token_error = b'{"ok":false,"code":"INVALID_VALUE","message":"claim token mismatch"}'
        for reply in (None, (404, {}, b""), (503, {}, token_error), (200, {}, token_error)):
            with self.subTest(reply=reply), responses(reply) as (client, calls):
                with self.assertRaises(FlowerError) as failed:
                    client.complete_batch("jobs", [{"id": "job", "token": "token"}])
                self.assertEqual(len(calls), 1)
                self.assertEqual(failed.exception.business_refusal, reply is not None and reply[0] == 200)

    def test_ambiguous_settlement_reconnects_and_polls_after_the_lease(self):
        from outbound import run_worker

        token_error = b'{"ok":false,"code":"INVALID_VALUE","message":"claim token mismatch"}'
        empty = (200, {}, b'{"ok":true,"items":[],"batch_complete":true}')
        denied = (403, {}, b'{"ok":false,"code":"forbidden","message":"test finished"}')
        for size, response, capable in (
                (2, (503, {}, token_error), True),
                (1, (503, {}, token_error), True),
                (2, (404, {}, b'{"ok":false,"code":"not_found"}'), False),
                (2, (200, {}, b'{"ok":true}'), True)):
            items = [{"id": str(i), "token": f"token-{i}"} for i in range(size)]
            poll = (200, {}, json.dumps({"ok": True, "items": items, "batch_complete": True}).encode())
            with (self.subTest(size=size, response=response),
                  responses(poll, response, empty, denied) as (client, calls),
                  patch("outbound.logical.session", return_value=nullcontext(None)),
                  patch("outbound.commit_claims", return_value=[(item, "applied") for item in items]),
                  patch("outbound.time.sleep") as sleep, redirect_stderr(StringIO()) as log):
                with self.assertRaisesRegex(FlowerError, "test finished"):
                    run_worker("", client, once=False, lease_ms=2000, coalesce_ms=0)
                settlement = "complete-batch" if size > 1 else "complete"
                self.assertEqual([path.rsplit("/", 1)[-1] for path, _ in calls],
                                 ["poll", settlement, "poll", "poll"])
                self.assertEqual([call.args[0] for call in sleep.call_args_list], [2, .25])
                self.assertIn("reconnecting in 2s", log.getvalue())
                if response[0] == 503:
                    self.assertIn("HTTP 503 (INVALID_VALUE)", log.getvalue())
                self.assertEqual(client.batch_complete, capable)

    def test_missing_database_group_does_not_disable_batch_support(self):
        advertised = (200, {}, b'{"ok":true,"items":[],"batch_complete":true}')
        missing_group = (404, {}, b'{"ok":false,"code":"unknown_group","message":"partition names no listed group"}')
        with responses(advertised, missing_group) as (client, calls):
            client.poll("jobs", "recipient", 2, 30000)
            with self.assertRaises(FlowerError) as failed:
                client.complete_batch("jobs", [{"id": "job", "token": "token"}])
            self.assertEqual((failed.exception.code, failed.exception.http_status), ("unknown_group", 404))
            self.assertTrue(client.batch_complete)
            self.assertEqual(len(calls), 2)

    def test_gateway_outage_is_retryable_without_repeating_a_poll(self):
        for status, body, code in ((503, b"<p>Upstream offline</p>", "unavailable"),
                                   (502, b'{"detail":"upstream offline"}', "unavailable"),
                                   (429, b"", "overloaded"), (403, b"Unauthorized", "HTTP_403")):
            with self.subTest(status=status), responses((status, {"Retry-After": "3"}, body)) as (client, calls):
                with self.assertRaises(FlowerError) as failed:
                    client.poll("delivery_events", "recipient", 2, 30000)
                self.assertEqual((failed.exception.code, failed.exception.retry_after_ms), (code, 3000))
                self.assertEqual(len(calls), 1)

        # Retain the application diagnostic alongside the ambiguous HTTP status.
        body = b'{"ok":false,"code":"FENCED","message":"handoff","retry_after_ms":9}'
        with (patch("flower.time.time", return_value=0),
              responses((503, {"Retry-After": "Thu, 01 Jan 1970 00:00:02 GMT"}, body)) as (client, calls)):
            with self.assertRaises(FlowerError) as failed:
                client.poll("delivery_events", "recipient", 2, 30000)
            self.assertEqual((failed.exception.code, failed.exception.http_status, failed.exception.retry_after_ms),
                             ("FENCED", 503, 2000))
            self.assertEqual(len(calls), 1)
