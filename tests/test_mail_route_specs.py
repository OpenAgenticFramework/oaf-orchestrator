# SPDX-License-Identifier: Apache-2.0
# Copyright 2026 AInvirion - Xpertians

"""An ``imap_smtp`` connection's mail routes reach the box as brokered routes (#668).

The orchestrator reads M05's ``route_specs`` over the listener, and ``RouteSpec`` forbids unknown
keys, so a mail spec is readable only from the kernel that names its ``mail`` endpoint. Read here
the way the listener answers it (JSON), then through ``connection_routes``: both templates become a
broker ``RouteBinding`` and a box route, and nothing is listed as ``injected``.
"""

from typing import Any

from oaf_kernel.context import Actor, TenantContext
from oaf_kernel.contracts.m05_tools import ConnectionInfo, RouteSpec, RouteSpecs, mail_route_specs
from oaf_kernel.ids import new_id
from pydantic import SecretStr

from oaf_orchestrator.agent_runs.spec_builder import connection_routes

#: ``route_specs``' answer as oaf-api sends it over the listener, written out by hand from M05 and
#: M10 *Mail routes* (with OpenAgenticFramework#722): a ``mail`` endpoint, and **no** ``base_url``
#: or ``inject_header`` key at all. Not the kernel model's own output, so a kernel that cannot read
#: what the API sends fails here.
WIRE = """{"routes": [
 {"route": "con_mail.mail_read", "connection_id": "con_mail", "template": "mail_read",
  "delivery": "brokered", "inject_scheme": null, "inject_encoding": "raw",
  "secret_id": "sec_mail", "secret_field": "password", "auth": "api_key",
  "allowed": [
   {"method": "GET", "path": "/mailboxes/{id}/messages",
    "query_keys": ["limit", "message_id", "query", "since", "unseen"], "query_fixed": []},
   {"method": "GET", "path": "/mailboxes/{id}/messages/{number}", "query_keys": [],
    "query_fixed": []},
   {"method": "POST", "path": "/mailboxes/{id}/messages/{number}/seen", "query_keys": [],
    "query_fixed": []}],
  "mail": {"protocol": "imap", "host": "imap.example.test", "port": 993, "tls": "implicit",
           "username": null, "sender": null, "mailboxes": ["INBOX", "Sent"]}},
 {"route": "con_mail.mail_send", "connection_id": "con_mail", "template": "mail_send",
  "delivery": "brokered", "inject_scheme": null, "inject_encoding": "raw",
  "secret_id": "sec_mail", "secret_field": "password", "auth": "api_key",
  "allowed": [{"method": "POST", "path": "/messages", "query_keys": [], "query_fixed": []}],
  "mail": {"protocol": "smtp", "host": "smtp.example.test", "port": 465, "tls": "implicit",
           "username": null, "sender": null, "mailboxes": []}}
]}"""


class _Tools:
    def __init__(self, wire: str) -> None:
        self.specs = RouteSpecs.model_validate_json(wire).routes

    async def route_specs(self, ctx: TenantContext, ids: list[str]) -> list[RouteSpec]:
        return [s for s in self.specs if s.connection_id in ids]


def _ctx() -> TenantContext:
    run = new_id("run")
    return TenantContext(
        tenant_id=new_id("ten"),
        actor=Actor(kind="run", id=run),
        credential="run",
        credential_hash=SecretStr("planted"),
        source="system",
        request_id=new_id("req"),
    )


def test_the_wire_has_no_base_url_and_matches_what_the_kernel_builds() -> None:
    """The fixture is the API's shape: no HTTP keys, and equal to the kernel's own expansion."""
    assert '"base_url"' not in WIRE and '"inject_header"' not in WIRE
    info = ConnectionInfo(
        connection_id="con_mail",
        name="Office mail",
        kind="imap_smtp",
        status="ok",
        secret_hosts=("imap.example.test", "smtp.example.test"),
        secret_id="sec_mail",
    )
    built = mail_route_specs(info, imap_host="imap.example.test", smtp_host="smtp.example.test")
    assert RouteSpecs.model_validate_json(WIRE).routes == list(built)


async def test_mail_specs_become_brokered_routes_and_nothing_is_injected() -> None:
    tools: Any = _Tools(WIRE)
    routes = await connection_routes(
        _ctx(), tools=tools, connection_ids=["con_mail"], broker_url="http://broker:8080/"
    )
    assert [(b.route, b.connection_id) for b in routes.bindings] == [
        ("con_mail.mail_read", "con_mail"),
        ("con_mail.mail_send", "con_mail"),
    ]
    assert [r.base_url for r in routes.box_routes] == [
        "http://broker:8080/c/con_mail.mail_read",
        "http://broker:8080/c/con_mail.mail_send",
    ]
    assert routes.injected == () and routes.minted == ()
