"""Opens a pull request for an approved, verified fix. Never merges."""
from __future__ import annotations

import json
import os
import subprocess
import urllib.request

from .. import patching
from ..events import Event, Patch, Topics
from .base import Agent


def _git(repo: str, *args: str) -> str:
    return subprocess.run(["git", "-C", repo, *args], check=True, capture_output=True, text=True).stdout.strip()


def pr_body(inc, test_path: str) -> str:
    dx = inc.context["diagnosis"]
    return f"""## Automated remediation for {inc.id} ({inc.severity})

**Summary:** {dx['summary']}

**Root cause:** {dx['root_cause']}

**Fix:** {inc.context['patch']['rationale']}

### Evidence
- Reproduced in sandbox: `{test_path}` failed before the fix.
- Verified in a fresh sandbox: regression test and full test suite pass with the fix.
- Policy checks passed (allowed paths, size limits, forbidden patterns).

### Diff
```diff
{inc.context['diff']}```

_Opened by remediator after human approval. This PR is never merged automatically._
"""


class PRAgent(Agent):
    name = "pr"
    subscriptions = (Topics.APPROVAL_DECIDED,)

    async def handle(self, event: Event) -> None:
        req = event.payload
        if req["action"] != "open_pr":
            return
        inc = self.ctx.incidents.get(event.incident_id)
        if req["status"] != "approved":
            return await self.escalate(inc.id, f"PR {req['status']} by {req['decided_by']}: {req.get('reason')}", event)
        decision = self.ctx.policy.check_action("open_pr")  # re-check: rate limits may have changed
        if not decision.allowed:
            return await self.escalate(inc.id, "open_pr blocked at execution: " + "; ".join(decision.reasons), event)
        result = await self.blocking(self._open_pr, inc, req)
        self.ctx.policy.record("open_pr")
        self.ctx.incidents.transition(inc.id, "pr_opened", **result)
        await self.emit(Topics.PR_OPENED, inc.id, result, event)

    def _open_pr(self, inc, req) -> dict:
        target = self.ctx.target(inc.service)
        repo = target.repo_root
        branch = f"remediation/{inc.id}"
        base = _git(repo, "rev-parse", "--abbrev-ref", "HEAD")
        test_path = inc.context["repro_test_path"]
        body = pr_body(inc, test_path)
        title = f"fix: {inc.context['patch']['summary']} ({inc.id})"
        _git(repo, "checkout", "-q", "-b", branch)
        try:
            patching.apply(repo, Patch.model_validate(inc.context["patch"]))
            full = os.path.join(repo, test_path)
            os.makedirs(os.path.dirname(full), exist_ok=True)
            with open(full, "w") as f:
                f.write(inc.context["repro_test"])
            _git(repo, "add", "-A")
            _git(repo, "-c", "user.name=remediator-bot", "-c", "user.email=remediator-bot@users.noreply.github.com",
                 "commit", "-q", "-m", f"{title}\n\nApproved-by: {req['decided_by']}\nIncident: {inc.id}")
            sha = _git(repo, "rev-parse", "HEAD")
        finally:
            _git(repo, "checkout", "-q", base)
        out = {"branch": branch, "base": base, "commit": sha, "title": title, "approved_by": req["decided_by"]}
        token = os.environ.get("GITHUB_TOKEN")
        if target.github_repo and token:
            _git(repo, "push", "-q", "origin", branch)
            data = json.dumps({"title": title, "head": branch, "base": base, "body": body, "draft": True}).encode()
            r = urllib.request.Request(f"https://api.github.com/repos/{target.github_repo}/pulls", data=data,
                                       method="POST", headers={"Authorization": f"Bearer {token}",
                                                               "Accept": "application/vnd.github+json"})
            with urllib.request.urlopen(r, timeout=30) as resp:
                out["url"] = json.loads(resp.read())["html_url"]
        else:
            pr_dir = os.path.join(repo, ".remediator", "prs")
            os.makedirs(pr_dir, exist_ok=True)
            path = os.path.join(pr_dir, f"{inc.id}.md")
            with open(path, "w") as f:
                f.write(f"# {title}\n\nbranch: `{branch}` -> `{base}`\n\n{body}")
            out["dry_run"] = path
        return out
