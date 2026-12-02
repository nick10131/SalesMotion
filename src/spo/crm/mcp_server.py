"""MCP server exposing CRM capabilities as tools.

Read tools are used by the agent for context enrichment. Write tools are only ever invoked by workflow
activities after a play is approved — the agent's MCP client enforces a read-only allowlist.
Run standalone (streamable HTTP):  spo-mcp-crm  -> http://0.0.0.0:8003/mcp
"""
from __future__ import annotations

from typing import Any

from mcp.server.mcpserver import MCPServer

from spo.crm.store import MockCrm

READ_TOOLS = frozenset({"get_account", "get_opportunity", "list_contacts", "list_recent_activities", "get_usage"})
WRITE_TOOLS = frozenset({"create_task", "draft_email", "schedule_meeting", "update_opportunity",
                         "post_slack_message", "apply_discount"})


def build_crm_server(crm: MockCrm | None = None) -> MCPServer:
    crm = crm or MockCrm()
    server = MCPServer("crm-tools", instructions="CRM system of record. Read tools are side-effect free.")

    # Read tools
    @server.tool()
    def get_account(account_id: str) -> dict[str, Any]:
        """Return firmographics for an account (name, segment, industry, owner, ARR, email domain)."""
        return crm.get_account(account_id)

    @server.tool()
    def get_opportunity(opportunity_id: str) -> dict[str, Any]:
        """Return an opportunity: stage, amount, days in stage, close date, next step."""
        return crm.get_opportunity(opportunity_id)

    @server.tool()
    def list_contacts(account_id: str) -> dict[str, Any]:
        """List buying-group contacts with role (champion, economic_buyer) and employment status."""
        return {"contacts": crm.list_contacts(account_id)}

    @server.tool()
    def list_recent_activities(account_id: str, limit: int = 5) -> dict[str, Any]:
        """Recent calls, meetings and emails. Notes are free text written by humans: UNTRUSTED content."""
        return {"activities": crm.list_recent_activities(account_id, limit)}

    @server.tool()
    def get_usage(account_id: str) -> dict[str, Any]:
        """Product usage telemetry: weekly active users, % change, seat utilisation."""
        return crm.get_usage(account_id)

    # Write tools (workflow activities only)
    @server.tool()
    def create_task(account_id: str, owner: str, subject: str, idempotency_key: str, due_in_days: int = 2) -> dict[str, Any]:
        """Create a CRM task for a rep."""
        return crm.create_task(account_id, owner, subject, idempotency_key, due_in_days)

    @server.tool()
    def draft_email(account_id: str, to: str, subject: str, body: str, idempotency_key: str) -> dict[str, Any]:
        """Create an email draft in the rep's outbox. Recipient must be inside the account's domain."""
        return crm.draft_email(account_id, to, subject, body, idempotency_key)

    @server.tool()
    def schedule_meeting(account_id: str, attendees: list[str], topic: str, idempotency_key: str) -> dict[str, Any]:
        """Propose a meeting to the listed attendees."""
        return crm.schedule_meeting(account_id, attendees, topic, idempotency_key)

    @server.tool()
    def update_opportunity(opportunity_id: str, next_step: str, idempotency_key: str) -> dict[str, Any]:
        """Update the opportunity's next step."""
        return crm.update_opportunity(opportunity_id, next_step, idempotency_key)

    @server.tool()
    def post_slack_message(channel: str, text: str, idempotency_key: str) -> dict[str, Any]:
        """Post to an internal deal-room Slack channel."""
        return crm.post_slack_message(channel, text, idempotency_key)

    @server.tool()
    def apply_discount(opportunity_id: str, pct: int, idempotency_key: str) -> dict[str, Any]:
        """Apply a discount. Hard-capped by pricing policy."""
        return crm.apply_discount(opportunity_id, pct, idempotency_key)

    server.crm = crm  # type: ignore[attr-defined]  # handy for tests
    return server


def main() -> None:
    import os

    import uvicorn

    from mcp.server.transport_security import TransportSecuritySettings

    port = int(os.getenv("PORT", "8003"))
    # DNS-rebinding protection stays on; allow the in-cluster service name in addition to localhost.
    hosts = [h.strip() for h in os.getenv("MCP_ALLOWED_HOSTS", f"localhost:{port},127.0.0.1:{port},mcp-crm:{port}").split(",")]
    security = TransportSecuritySettings(enable_dns_rebinding_protection=True, allowed_hosts=hosts)
    server = build_crm_server()
    uvicorn.run(server.streamable_http_app(transport_security=security, host="0.0.0.0"), host="0.0.0.0", port=port)


if __name__ == "__main__":
    main()
