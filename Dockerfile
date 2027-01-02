# The platform (python -m remediator.serve). Built from the repository root:
#   docker build -t guardrail:0.1.0 .
# With the local sandbox, the monitored services' test suites run in this image, so it has to hold
# their dependencies. Those of the demo services are included; extend the image for your own.
ARG BASE=python:3.12-slim
FROM ${BASE}
RUN command -v git >/dev/null || \
    (apt-get update && apt-get install -y --no-install-recommends git ca-certificates && rm -rf /var/lib/apt/lists/*)
# git reads the token from the environment when it needs one: it is never written to disk or to a URL.
RUN git config --system credential.https://github.com.helper \
    '!f() { [ "$1" = get ] && [ -n "$GITHUB_TOKEN" ] && printf "username=x-access-token\npassword=%s\n" "$GITHUB_TOKEN"; }; f'
WORKDIR /opt/guardrail
COPY pyproject.toml ./
COPY remediator ./remediator
RUN pip install --no-cache-dir ".[redis,claude]" "pytest>=8"
RUN useradd --uid 10001 --create-home guardrail
USER 10001:10001
WORKDIR /data
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
ENTRYPOINT ["python", "-m", "remediator.serve"]
CMD ["--config", "/etc/guardrail/config.yaml"]
