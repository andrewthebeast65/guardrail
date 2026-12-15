"""Control-plane API: inspect incidents and record human approval decisions."""
from __future__ import annotations

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel

from .approvals import ApprovalError
from .orchestrator import Platform


class DecisionIn(BaseModel):
    approved: bool
    approver: str
    reason: str = ""


def create_app(platform: Platform) -> FastAPI:
    app = FastAPI(title="remediator control plane")
    ctx = platform.ctx

    @app.get("/incidents")
    def incidents():
        return [i.model_dump(include={"id", "service", "kind", "severity", "state", "opened_at"})
                for i in ctx.incidents.all()]

    @app.get("/incidents/{incident_id}")
    def incident(incident_id: str):
        try:
            return ctx.incidents.get(incident_id).model_dump()
        except KeyError:
            raise HTTPException(404)

    @app.get("/approvals")
    def approvals():
        return [a.model_dump() for a in ctx.approvals.pending()]

    @app.post("/approvals/{approval_id}/decision")
    async def decide(approval_id: str, d: DecisionIn):
        try:
            req = await ctx.approvals.decide(approval_id, d.approved, d.approver, d.reason)
        except ApprovalError as exc:
            raise HTTPException(409, str(exc))
        return req.model_dump()

    @app.get("/audit")
    def audit(limit: int = 200):
        return ctx.bus.audit.entries[-limit:]

    return app
