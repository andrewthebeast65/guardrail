"""Client for the checkout service. Every call is one client span, tagged with the service it calls."""
import json
import os
import urllib.error
import urllib.request

from .errors import DependencyError, InvalidInput
from .tracing import client_span, trace_headers

SERVICE = "checkout"
URL = os.environ.get("CHECKOUT_URL", "http://127.0.0.1:8099")
TIMEOUT_S = 3.0
# Service-to-service traffic never goes through an outbound proxy.
_opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))


def checkout(items: list[dict], coupon: str | None) -> dict:
    request = urllib.request.Request(f"{URL}/checkout", method="POST",
                                     data=json.dumps({"items": items, "coupon": coupon}).encode(),
                                     headers={"content-type": "application/json"})
    with client_span("checkout POST /checkout", **{"peer.service": SERVICE}):
        for name, value in trace_headers().items():
            request.add_header(name, value)
        try:
            with _opener.open(request, timeout=TIMEOUT_S) as response:
                return json.loads(response.read())
        except urllib.error.HTTPError as exc:
            if exc.code == 422:
                raise InvalidInput("checkout refused the order") from exc
            if exc.code >= 500:
                raise DependencyError(SERVICE, "http_5xx", f"answered HTTP {exc.code}") from exc
            raise  # any other 4xx means that we sent a bad request: our bug, not theirs
        except TimeoutError as exc:
            raise DependencyError(SERVICE, "timeout", f"no answer within {TIMEOUT_S:g}s") from exc
        except OSError as exc:  # URLError included
            timed_out = isinstance(getattr(exc, "reason", None), TimeoutError)
            raise DependencyError(SERVICE, "timeout" if timed_out else "unreachable", str(exc)) from exc
