class InvalidInput(ValueError):
    """The client sent something we cannot process; mapped to HTTP 422."""


class DependencyError(RuntimeError):
    """A service we call failed us; mapped to HTTP 502.

    `dependency` goes on the captured error. It is what tells the platform that the fault is on the
    other side of the call: `service` is who failed, `failure` is http_5xx, timeout or unreachable.
    """

    def __init__(self, service: str, failure: str, detail: str):
        super().__init__(f"{service}: {detail}")
        self.dependency = {"service": service, "failure": failure}
