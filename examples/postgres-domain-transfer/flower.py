"""Small synchronous adapter for the Flower v1 call and queue protocols."""

import email.utils
import http.client
import json
import math
import os
import ssl
import threading
import time
import uuid
from urllib.parse import urlsplit


class FlowerError(RuntimeError):
    def __init__(self, code, message, retry_after_ms=0, *, http_status=None, business_refusal=False):
        super().__init__(f"{code}: {message}")
        self.code = code
        self.message = message
        self.retry_after_ms = retry_after_ms
        self.http_status = http_status
        self.business_refusal = business_refusal


def retry_hint_ms(header):
    if not header:
        return 0
    try:
        if header.isascii() and header.isdigit():
            return int(header) * 1000
        deadline = email.utils.parsedate_to_datetime(header).timestamp()
        return max(0, math.ceil((deadline - time.time()) * 1000))
    except (ValueError, OverflowError, OSError):
        return 0


class Flower:
    """Reuse one HTTP connection per thread. Preserve identities on transport replay."""

    def __init__(self, subject="operator", token=None):
        self.url = urlsplit(os.environ.get("FLOWER_URL", "http://127.0.0.1:8080"))
        if (self.url.scheme not in ("http", "https") or not self.url.hostname or
                self.url.username is not None or self.url.query or self.url.fragment):
            raise ValueError("FLOWER_URL must be an HTTP(S) endpoint")
        self.token = token if token is not None else os.environ.get("FLOWER_TOKEN")
        self.db = os.environ.get("FLOWER_DB", "deliveries")
        self.module = os.environ.get("FLOWER_MODULE", "delivery")
        self.subject = subject
        self.local = threading.local()

    def close(self):
        """Close this thread's connection, including after an interrupted request."""
        connection = getattr(self.local, "connection", None)
        if connection is not None:
            connection.close()
            self.local.connection = None

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()

    def _post(self, path, body, *, replay=False):
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        payload = json.dumps(body, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()
        endpoint = self.url.path.rstrip("/") + path
        for attempt in range(2):
            connection = getattr(self.local, "connection", None)
            if connection is None:
                transport = (http.client.HTTPSConnection if self.url.scheme == "https"
                             else http.client.HTTPConnection)
                connection = transport(self.url.hostname, self.url.port, timeout=30)
                self.local.connection = connection
            try:
                connection.request("POST", endpoint, payload, headers)
                reply = connection.getresponse()
                raw = reply.read()
            except (OSError, http.client.HTTPException) as exc:
                self.close()
                if isinstance(exc, ssl.SSLCertVerificationError):
                    raise FlowerError("tls_certificate", f"Flower certificate verification failed: {exc}") from exc
                if replay and attempt == 0 and isinstance(exc, (ConnectionError, http.client.IncompleteRead)):
                    continue
                raise FlowerError("transport", f"Connection interrupted during {path}: {exc}") from exc
            break
        try:
            result = json.loads(raw)
        except ValueError:
            result = None
        # A reverse proxy may return HTML, an empty body or its own JSON
        # envelope while the Flower member restarts. Only Flower's envelope
        # can confirm success. A claim with an unknown outcome is not replayed.
        success = 200 <= reply.status < 300
        if not isinstance(result, dict):
            result = {}
        if success and type(result.get("ok")) is not bool:
            raise FlowerError("invalid_response", f"Missing Flower outcome at {path}", http_status=reply.status)
        if not success or result.get("ok") is not True:
            fallback = {429: "overloaded", 502: "unavailable", 503: "unavailable", 504: "unavailable"}
            code = result.get("code") if result.get("ok") is False else None
            if not isinstance(code, str):
                code = None
            delay = result.get("retry_after_ms")
            delay = delay if type(delay) is int and delay > 0 else 0
            raise FlowerError(code or fallback.get(reply.status, f"HTTP_{reply.status}"),
                              result.get("message") or f"HTTP {reply.status} at {path}",
                              max(delay, retry_hint_ms(reply.getheader("Retry-After"))),
                              http_status=reply.status,
                              business_refusal=reply.status == 200 and result.get("ok") is False)
        return result

    def _call(self, path, name, args, **extra):
        body = {"db": self.db, "module": self.module, "name": name,
                "args": {} if args is None else args, "principal": {"subject": self.subject}}
        return self._post(path, dict(body, **extra), replay=True)["value"]

    def query(self, name, args=None):
        # A concurrent commit can invalidate the server's query snapshot. The
        # guest still checks the requested generation and position on every retry.
        for attempt in range(6):
            try:
                return self._call("/v1/query", name, args)
            except FlowerError as exc:
                if exc.code != "stale_replica" or attempt == 5:
                    raise
                time.sleep(.01 * 2 ** attempt)

    def mutate(self, name, args=None):
        return self._call("/v1/mutate", name, args,
                          idempotency_key=str(uuid.uuid4()))

    def mark(self, id, command_id):
        # The guest checks its permanent command ledger before the authority
        # fence. An interrupted HTTP call can replay this same business identity.
        return self._call("/v1/mutate", "mark", {"id": id, "command_id": command_id})

    def poll(self, queue, owner, limit, lease_ms):
        response = self._post("/v1/queue/poll", {"db": self.db, "queue": queue, "owner": owner,
                                                 "limit": limit, "lease_ms": lease_ms})
        return self._claims(response)

    def _claims(self, response):
        items = response.get("items")
        if not isinstance(items, list):
            raise FlowerError("invalid_response", "Queue response has no list of claimed items")
        self.local.batch_complete = response.get("batch_complete") is True
        return items

    @property
    def batch_complete(self):
        return getattr(self.local, "batch_complete", False) and not getattr(self.local, "batch_route_missing", False)

    def complete(self, queue, id, token, *, next_claim=None):
        body = {"db": self.db, "queue": queue, "id": id, "token": token}
        if next_claim is not None:
            body["next"] = next_claim
        response = self._post("/v1/queue/complete", body)
        if next_claim is not None:
            return self._claims(response)

    def complete_batch(self, queue, claims, *, next_claim=None):
        body = {"db": self.db, "queue": queue, "claims": claims}
        if next_claim is not None:
            body["next"] = next_claim
        try:
            response = self._post("/v1/queue/complete-batch", body)
        except FlowerError as error:
            # Native routers return an empty 404 for an unmatched path and an
            # explicit unknown_group for an unroutable database. Gateways may
            # add a generic not-found code to their missing-route response.
            if error.http_status == 404 and error.code.lower() in ("http_404", "not_found", "route_not_found"):
                # An older forwarding member can pass on a leader's capability
                # but lack its route. Future polls use singles, even on reconnect.
                # This batch has an unknown outcome and must await redelivery.
                self.local.batch_route_missing = True
                raise FlowerError("unavailable", "Queue batch endpoint disappeared after poll",
                                  error.retry_after_ms, http_status=404) from error
            raise
        return self._claims(response)

    def release(self, queue, id, token, delay_ms=0):
        self._post("/v1/queue/release", {"db": self.db, "queue": queue, "id": id, "token": token,
                                        "delay_ms": delay_ms})


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Submit mark delivered through the trusted gateway.")
    parser.add_argument("command_id", help="Stable identity retained by the application across retries")
    parser.add_argument("id", help="Delivery identity")
    args = parser.parse_args()
    try:
        with Flower("delivery") as client:
            print(json.dumps(client.mark(args.id, args.command_id)))
    except (FlowerError, ValueError) as exc:
        raise SystemExit(str(exc)) from exc
