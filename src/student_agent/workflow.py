"""Multi-agent complaint investigation workflow for Day 24 (K5 L3A Track 3).

Architecture:
- Coordinator: parses the complaint, dispatches specialist agents, synthesizes the draft.
- Specialists (each restricted to its domain tools via an explicit allowlist):
  - order-agent: get_order, get_order_items, get_seller
  - payment-agent: get_payments
  - shipment-agent: get_shipment
  - refund-agent: get_refunds
  - policy-agent: get_policy
- Verifier: calls no MCP tools; verifies cross-field invariants and downgrades on failure.

All external facts come strictly through ``gateway`` (MCP Evidence Gateway).
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from . import OUTPUT_SCHEMA_VERSION
from .fallback import FALLBACK_CONFIDENCE, insufficient_evidence_output
from .resilience import ResilientGateway
from .trace import TraceWriter

TWO_DP = Decimal("0.01")
AMOUNT_TOLERANCE = Decimal("0.01")

# Tool allowlist per specialist actor (least privilege).
AGENT_TOOL_SCOPE: dict[str, frozenset[str]] = {
    "order-agent": frozenset({"get_order", "get_order_items", "get_seller"}),
    "payment-agent": frozenset({"get_payments"}),
    "shipment-agent": frozenset({"get_shipment"}),
    "refund-agent": frozenset({"get_refunds"}),
    "policy-agent": frozenset({"get_policy"}),
}

PAYMENT_KEYWORDS = (
    "charged twice",
    "double charge",
    "same charge twice",
    "more than one charge",
    "several payments",
    "charged more",
    "does not match",
    "overcharg",
    "payment",
    "amount taken",
)
DELIVERY_KEYWORDS = (
    "late",
    "promised date",
    "never received",
    "shipping",
    "package",
    "arrived",
    "deliver",
)


def _money(value: Any) -> Decimal:
    return Decimal(str(value)).quantize(TWO_DP, rounding=ROUND_HALF_UP)


def _parse_dt(raw: str | None) -> datetime | None:
    if not raw:
        return None
    cleaned = raw.strip().replace("Z", "").replace("T", " ")
    try:
        return datetime.fromisoformat(cleaned)
    except ValueError:
        return None


def _classify_complaint_domain(message: str) -> str:
    lower = message.lower()
    if any(kw in lower for kw in PAYMENT_KEYWORDS):
        return "payment"
    if any(kw in lower for kw in DELIVERY_KEYWORDS):
        return "delivery"
    return "unknown"


@dataclass
class CaseEvidenceBook:
    """Tracks every MCP evidence envelope received within a single case."""

    case_id: str
    by_ref: dict[str, dict[str, Any]] = field(default_factory=dict)
    consumed_refs: set[str] = field(default_factory=set)

    def record(self, evidence: dict[str, Any]) -> str:
        ref = str(evidence["evidence_ref"])
        self.by_ref[ref] = evidence
        return ref


class AgentBus:
    """Typed coordinator/specialist helper enforcing tool scopes and observable tracing."""

    def __init__(self, case_id: str, gateway: ResilientGateway, trace: TraceWriter) -> None:
        self.case_id = case_id
        self.gateway = gateway
        self.trace = trace
        self.book = CaseEvidenceBook(case_id)

    def assign(self, target: str, decision_code: str) -> None:
        self.trace.emit(
            case_id=self.case_id,
            event_type="task_assigned",
            actor="coordinator",
            target=target,
            decision_code=decision_code,
        )

    async def call_tool(self, actor: str, tool_name: str, **arguments: str) -> dict[str, Any]:
        allowed = AGENT_TOOL_SCOPE.get(actor, frozenset())
        if tool_name not in allowed:
            raise PermissionError(f"{actor} is not permitted to call {tool_name}")
        evidence = await self.gateway.call(tool_name, case_id=self.case_id, **arguments)
        ref = self.book.record(evidence)
        self.book.consumed_refs.add(ref)
        self.trace.emit(
            case_id=self.case_id,
            event_type="tool_result_consumed",
            actor=actor,
            tool_name=tool_name,
            evidence_refs=[ref],
        )
        return evidence

    def handoff(
        self,
        actor: str,
        decision_code: str,
        *,
        target: str = "coordinator",
        evidence_refs: list[str] | None = None,
    ) -> None:
        self.trace.emit(
            case_id=self.case_id,
            event_type="handoff",
            actor=actor,
            target=target,
            decision_code=decision_code,
            evidence_refs=evidence_refs,
        )

    def policy_decided(self, decision_code: str, evidence_refs: list[str]) -> None:
        self.trace.emit(
            case_id=self.case_id,
            event_type="policy_decided",
            actor="policy-agent",
            decision_code=decision_code,
            evidence_refs=evidence_refs,
        )


# --- Specialist Agents -----------------------------------------------------------------------


async def _order_agent_lookup(bus: AgentBus, order_id: str) -> dict[str, Any]:
    bus.assign("order-agent", "LOOKUP_ORDER")
    order_ev = await bus.call_tool("order-agent", "get_order", order_id=order_id)
    found = order_ev["data"].get("found", True) is not False
    code = "ORDER_FOUND" if found else "ORDER_NOT_FOUND"
    bus.handoff("order-agent", code, evidence_refs=[order_ev["evidence_ref"]])
    return order_ev


async def _order_agent_items(bus: AgentBus, order_id: str) -> dict[str, Any]:
    bus.assign("order-agent", "LOOKUP_ORDER_ITEMS")
    items_ev = await bus.call_tool("order-agent", "get_order_items", order_id=order_id)
    items = items_ev["data"].get("items", [])
    code = "ITEMS_FOUND" if items else "ITEMS_EMPTY"
    bus.handoff("order-agent", code, evidence_refs=[items_ev["evidence_ref"]])
    return items_ev


async def _order_agent_sellers(bus: AgentBus, seller_ids: list[str]) -> list[dict[str, Any]]:
    if not seller_ids:
        return []
    bus.assign("order-agent", "LOOKUP_SELLERS")
    evs: list[dict[str, Any]] = []
    for sid in seller_ids:
        evs.append(await bus.call_tool("order-agent", "get_seller", seller_id=sid))
    bus.handoff("order-agent", "SELLERS_FETCHED", evidence_refs=[e["evidence_ref"] for e in evs])
    return evs


async def _payment_agent_check(bus: AgentBus, order_id: str) -> dict[str, Any]:
    bus.assign("payment-agent", "CHECK_PAYMENTS")
    pay_ev = await bus.call_tool("payment-agent", "get_payments", order_id=order_id)
    payments = pay_ev["data"].get("payments", [])
    code = "PAYMENTS_FOUND" if payments else "PAYMENTS_EMPTY"
    bus.handoff("payment-agent", code, evidence_refs=[pay_ev["evidence_ref"]])
    return pay_ev


async def _shipment_agent_check(bus: AgentBus, order_id: str) -> dict[str, Any]:
    bus.assign("shipment-agent", "CHECK_SHIPMENT")
    ship_ev = await bus.call_tool("shipment-agent", "get_shipment", order_id=order_id)
    found = ship_ev["data"].get("found", True) is not False
    code = "SHIPMENT_FOUND" if found else "SHIPMENT_NOT_FOUND"
    bus.handoff("shipment-agent", code, evidence_refs=[ship_ev["evidence_ref"]])
    return ship_ev


async def _refund_agent_check(bus: AgentBus, order_id: str) -> dict[str, Any]:
    bus.assign("refund-agent", "CHECK_REFUNDS")
    ref_ev = await bus.call_tool("refund-agent", "get_refunds", order_id=order_id)
    refunds = ref_ev["data"].get("refunds", [])
    code = "REFUNDS_FOUND" if refunds else "NO_REFUNDS"
    bus.handoff("refund-agent", code, evidence_refs=[ref_ev["evidence_ref"]])
    return ref_ev


async def _policy_agent_fetch(bus: AgentBus, topic: str, decision_code: str) -> dict[str, Any]:
    bus.assign("policy-agent", f"FETCH_POLICY_{topic.upper()}")
    pol_ev = await bus.call_tool("policy-agent", "get_policy", topic=topic)
    ref = pol_ev["evidence_ref"]
    bus.policy_decided(decision_code, [ref])
    bus.handoff("policy-agent", f"POLICY_{topic.upper()}_APPLIED", evidence_refs=[ref])
    return pol_ev


# --- Verifier Agent (no MCP calls) -----------------------------------------------------------


def _verify_and_finalize(
    output: dict[str, Any],
    book: CaseEvidenceBook,
    known_entity_ids: set[str],
    trace: TraceWriter,
) -> dict[str, Any]:
    """Check cross-field invariants before finalizing; downgrade on any violation."""
    cid = book.case_id
    failures: list[str] = []

    assessment = output["assessment"]
    issue = assessment["primary_issue"]
    status = assessment["case_status"]
    confidence = assessment["confidence"]
    fin = output["financial_resolution"]
    rec_refund = _money(fin["recommended_refund_brl"])
    line_sum = sum((_money(line["amount_brl"]) for line in fin["refund_lines"]), Decimal("0.00"))

    # 1. Refund line sum matches recommended_refund_brl
    if abs(line_sum - rec_refund) > Decimal("0.00"):
        failures.append("REFUND_SUM_MISMATCH")

    # 2. Status / refund / actions consistency
    actions = output["resolution_actions"]
    if len(actions) != len(set(actions)):
        failures.append("DUPLICATE_ACTIONS")
    if status == "no_action" and (rec_refund > Decimal("0.00") or fin["refund_lines"]):
        failures.append("NO_ACTION_WITH_REFUND")
    if status == "action_required" and not actions:
        failures.append("ACTION_REQUIRED_WITHOUT_ACTIONS")
    if issue == "insufficient_evidence" and (
        status != "needs_investigation" or rec_refund > Decimal("0.00") or confidence > 0.4
    ):
        failures.append("INSUFFICIENT_EVIDENCE_INCONSISTENT")

    # 3. Evidence provenance & trace linkage (every cited ref came from gateway in this case)
    cited_refs = output["evidence_refs"]
    if not cited_refs and issue != "insufficient_evidence":
        failures.append("MISSING_EVIDENCE_REFS")
    for ref in cited_refs:
        if ref not in book.by_ref or ref not in book.consumed_refs:
            failures.append("UNVERIFIED_EVIDENCE_REF")
            break

    # 4. Entity consistency (seller party_id in seller_ids; refund entity_id known)
    seller_ids = set(output["affected_entities"]["seller_ids"])
    for party in output["root_cause_analysis"]["responsible_parties"]:
        if party["party_type"] == "seller" and party["party_id"] not in seller_ids:
            failures.append("SELLER_PARTY_NOT_IN_ENTITIES")
    for line in fin["refund_lines"]:
        if line["entity_id"] and line["entity_id"] not in known_entity_ids:
            failures.append("REFUND_ENTITY_UNKNOWN")

    # 5. Confidence bounds
    if not (0.0 <= confidence <= 1.0):
        failures.append("CONFIDENCE_OUT_OF_BOUNDS")

    if failures:
        verified_refs = [r for r in cited_refs if r in book.by_ref and r in book.consumed_refs]
        degraded = insufficient_evidence_output(
            cid,
            reason=f"VERIFIER_{failures[0]}",
            evidence_refs=verified_refs,
        )
        trace.emit(
            case_id=cid,
            event_type="verification_completed",
            actor="verifier",
            decision_code=f"DOWNGRADED_{failures[0]}"[:80],
            evidence_refs=verified_refs or None,
            attributes={"passed": False, "failure_count": len(failures)},
        )
        return degraded

    trace.emit(
        case_id=cid,
        event_type="verification_completed",
        actor="verifier",
        decision_code="PASS",
        evidence_refs=cited_refs or None,
        attributes={"passed": True, "primary_issue": issue},
    )
    return output


# --- Output Builder Helper -------------------------------------------------------------------


def _build_output(
    *,
    case_id: str,
    primary_issue: str,
    case_status: str,
    confidence: float,
    order_ids: list[str] | None = None,
    item_ids: list[str] | None = None,
    seller_ids: list[str] | None = None,
    payment_references: list[str] | None = None,
    shipment_ids: list[str] | None = None,
    cause_code: str,
    responsible_parties: list[dict[str, Any]],
    evidence_refs: list[str],
    data_conflicts: list[dict[str, Any]] | None = None,
    refund_lines: list[dict[str, Any]] | None = None,
    resolution_actions: list[str],
) -> dict[str, Any]:
    lines = refund_lines or []
    total_refund = sum((_money(line["amount_brl"]) for line in lines), Decimal("0.00"))
    dedup_refs = list(dict.fromkeys(evidence_refs))
    dedup_actions = list(dict.fromkeys(resolution_actions))
    return {
        "schema_version": OUTPUT_SCHEMA_VERSION,
        "case_id": case_id,
        "assessment": {
            "primary_issue": primary_issue,
            "case_status": case_status,
            "confidence": round(confidence, 4),
        },
        "affected_entities": {
            "order_ids": list(dict.fromkeys(order_ids or [])),
            "item_ids": list(dict.fromkeys(item_ids or [])),
            "seller_ids": list(dict.fromkeys(seller_ids or [])),
            "payment_references": list(dict.fromkeys(payment_references or [])),
            "shipment_ids": list(dict.fromkeys(shipment_ids or [])),
        },
        "root_cause_analysis": {
            "ranked_causes": [{"cause_code": cause_code, "rank": 1}],
            "responsible_parties": responsible_parties,
        },
        "evidence_refs": dedup_refs,
        "data_conflicts": data_conflicts or [],
        "financial_resolution": {
            "currency": "BRL",
            "recommended_refund_brl": float(total_refund),
            "refund_lines": lines,
        },
        "resolution_actions": dedup_actions,
    }


def _find_duplicate_captures(payments: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Return extra duplicate captures sharing the same (authorization_id, payment_value)."""
    groups: dict[tuple[str, Decimal], list[dict[str, Any]]] = defaultdict(list)
    for payment in payments:
        if payment.get("status") != "captured":
            continue
        auth_id = str(payment.get("authorization_id") or "")
        val = _money(payment.get("payment_value", 0))
        if auth_id:
            groups[(auth_id, val)].append(payment)
    duplicates: list[dict[str, Any]] = []
    for group in groups.values():
        if len(group) > 1:
            ordered = sorted(
                group,
                key=lambda p: (
                    int(p.get("payment_sequential", 0)),
                    str(p.get("captured_at") or ""),
                ),
            )
            duplicates.extend(ordered[1:])
    return duplicates


# --- Main Coordinator Workflow ---------------------------------------------------------------


async def solve_case(
    case: dict[str, Any], gateway: ResilientGateway, trace: TraceWriter
) -> dict[str, Any]:
    """Coordinate specialist agents to investigate one e-commerce complaint via MCP."""
    cid = str(case["case_id"])
    bus = AgentBus(cid, gateway, trace)
    referenced_orders = case.get("referenced_order_ids") or []
    order_id = str(referenced_orders[0]) if referenced_orders else None

    if not order_id:
        draft = insufficient_evidence_output(cid, reason="NO_REFERENCED_ORDER_ID")
        return _verify_and_finalize(draft, bus.book, set(), trace)

    # Step 1: Order lookup (mandatory first step to establish order existence & status).
    order_ev = await _order_agent_lookup(bus, order_id)
    order_data = order_ev["data"]
    order_ref = order_ev["evidence_ref"]

    if order_data.get("found", True) is False:
        draft = _build_output(
            case_id=cid,
            primary_issue="insufficient_evidence",
            case_status="needs_investigation",
            confidence=0.25,
            cause_code="ORDER_NOT_FOUND",
            responsible_parties=[{"party_type": "unknown", "party_id": None}],
            evidence_refs=[order_ref],
            resolution_actions=["ESCALATE_TO_MANUAL_REVIEW"],
        )
        return _verify_and_finalize(draft, bus.book, set(), trace)

    order_status = str(order_data.get("order_status") or "").lower()
    known_entities: set[str] = {order_id}

    # Step 2A: Canceled orders -> check refunds first (pending/failed) else canceled_order_paid.
    if order_status == "canceled":
        refund_ev = await _refund_agent_check(bus, order_id)
        refunds = refund_ev["data"].get("refunds", [])
        refund_ref = refund_ev["evidence_ref"]
        for rf in refunds:
            if rf.get("refund_id"):
                known_entities.add(str(rf["refund_id"]))
            if rf.get("payment_reference"):
                known_entities.add(str(rf["payment_reference"]))

        if refunds:
            pol_ev = await _policy_agent_fetch(bus, "refund_sla", "APPLY_REFUND_SLA_POLICY")
            pol_ref = pol_ev["evidence_ref"]
            pay_refs = [str(r["payment_reference"]) for r in refunds if r.get("payment_reference")]
            failed = [r for r in refunds if str(r.get("status")).lower() == "failed"]
            if failed:
                lines = [
                    {
                        "reason_code": "REISSUE_FAILED_REFUND",
                        "amount_brl": float(_money(rf["amount"])),
                        "entity_id": str(rf["refund_id"]),
                    }
                    for rf in failed
                ]
                draft = _build_output(
                    case_id=cid,
                    primary_issue="refund_failed",
                    case_status="action_required",
                    confidence=0.95,
                    order_ids=[order_id],
                    payment_references=pay_refs,
                    cause_code="REFUND_FAILED_AT_PAYMENT_PROVIDER",
                    responsible_parties=[{"party_type": "payment_provider", "party_id": None}],
                    evidence_refs=[order_ref, refund_ref, pol_ref],
                    refund_lines=lines,
                    resolution_actions=["REISSUE_REFUND"],
                )
                return _verify_and_finalize(draft, bus.book, known_entities, trace)

            # Pending refund: check SLA window (received_at <= expected_by)
            pending = [r for r in refunds if str(r.get("status")).lower() == "pending"]
            if pending:
                received_dt = _parse_dt(case.get("received_at"))
                expected_dt = _parse_dt(pending[0].get("expected_by"))
                within_sla = (
                    received_dt is None or expected_dt is None or received_dt <= expected_dt
                )
                draft = _build_output(
                    case_id=cid,
                    primary_issue="refund_pending",
                    case_status="no_action" if within_sla else "action_required",
                    confidence=0.95 if within_sla else 0.75,
                    order_ids=[order_id],
                    payment_references=pay_refs,
                    cause_code="REFUND_PENDING_WITHIN_SLA" if within_sla else "REFUND_SLA_BREACHED",
                    responsible_parties=[{"party_type": "payment_provider", "party_id": None}],
                    evidence_refs=[order_ref, refund_ref, pol_ref],
                    resolution_actions=(
                        ["INFORM_CUSTOMER_REFUND_SLA"]
                        if within_sla
                        else ["ESCALATE_OVERDUE_REFUND"]
                    ),
                )
                return _verify_and_finalize(draft, bus.book, known_entities, trace)

        # No refund recorded for canceled order -> verify payments and apply refund policy.
        pay_ev = await _payment_agent_check(bus, order_id)
        payments = pay_ev["data"].get("payments", [])
        captured = [p for p in payments if p.get("status") == "captured"]
        pay_refs = [str(p["payment_reference"]) for p in captured if p.get("payment_reference")]
        known_entities.update(pay_refs)

        if captured:
            pol_ev = await _policy_agent_fetch(bus, "refund", "APPLY_CANCELED_REFUND_POLICY")
            total_paid = sum((_money(p["payment_value"]) for p in captured), Decimal("0.00"))
            draft = _build_output(
                case_id=cid,
                primary_issue="canceled_order_paid",
                case_status="action_required",
                confidence=0.95,
                order_ids=[order_id],
                payment_references=pay_refs,
                cause_code="ORDER_CANCELED_AFTER_PAYMENT",
                responsible_parties=[{"party_type": "platform", "party_id": None}],
                evidence_refs=[order_ref, pay_ev["evidence_ref"], pol_ev["evidence_ref"]],
                refund_lines=[
                    {
                        "reason_code": "CANCELED_ORDER_FULL_REFUND",
                        "amount_brl": float(total_paid),
                        "entity_id": order_id,
                    }
                ],
                resolution_actions=["ISSUE_FULL_REFUND"],
            )
            return _verify_and_finalize(draft, bus.book, known_entities, trace)

    # Step 2B: Unavailable orders -> inspect items (even if empty), payments, and refund policy.
    if order_status == "unavailable":
        items_ev = await _order_agent_items(bus, order_id)
        items = items_ev["data"].get("items", [])
        item_ids = [str(it["item_id"]) for it in items if it.get("item_id")]
        seller_ids = sorted({str(it["seller_id"]) for it in items if it.get("seller_id")})
        seller_evs = await _order_agent_sellers(bus, seller_ids)

        pay_ev = await _payment_agent_check(bus, order_id)
        payments = pay_ev["data"].get("payments", [])
        captured = [p for p in payments if p.get("status") == "captured"]
        pay_refs = [str(p["payment_reference"]) for p in captured if p.get("payment_reference")]
        known_entities.update(pay_refs)

        pol_ev = await _policy_agent_fetch(bus, "refund", "APPLY_UNAVAILABLE_REFUND_POLICY")
        total_paid = sum((_money(p["payment_value"]) for p in captured), Decimal("0.00"))
        ev_refs = [
            order_ref,
            items_ev["evidence_ref"],
            *[e["evidence_ref"] for e in seller_evs],
            pay_ev["evidence_ref"],
            pol_ev["evidence_ref"],
        ]
        parties = (
            [{"party_type": "seller", "party_id": sid} for sid in seller_ids]
            if seller_ids
            else [{"party_type": "platform", "party_id": None}]
        )
        draft = _build_output(
            case_id=cid,
            primary_issue="unavailable_order_paid",
            case_status="action_required",
            confidence=0.95,
            order_ids=[order_id],
            item_ids=item_ids,
            seller_ids=seller_ids,
            payment_references=pay_refs,
            cause_code="ORDER_UNAVAILABLE_AFTER_PAYMENT",
            responsible_parties=parties,
            evidence_refs=ev_refs,
            refund_lines=[
                {
                    "reason_code": "UNAVAILABLE_ORDER_FULL_REFUND",
                    "amount_brl": float(total_paid),
                    "entity_id": order_id,
                }
            ],
            resolution_actions=["ISSUE_FULL_REFUND"],
        )
        return _verify_and_finalize(draft, bus.book, known_entities, trace)

    # Step 2C: Delivered (or active) orders -> route by complaint domain, verified by evidence.
    domain = _classify_complaint_domain(str(case.get("customer_message") or ""))

    if domain == "payment":
        items_ev = await _order_agent_items(bus, order_id)
        items = items_ev["data"].get("items", [])
        item_ids = [str(it["item_id"]) for it in items if it.get("item_id")]
        seller_ids = sorted({str(it["seller_id"]) for it in items if it.get("seller_id")})
        expected_total = sum(
            (_money(it["price"]) + _money(it["freight_value"]) for it in items), Decimal("0.00")
        )

        pay_ev = await _payment_agent_check(bus, order_id)
        payments = pay_ev["data"].get("payments", [])
        captured = [p for p in payments if p.get("status") == "captured"]
        pay_refs = [str(p["payment_reference"]) for p in captured if p.get("payment_reference")]
        known_entities.update(pay_refs)
        total_captured = sum((_money(p["payment_value"]) for p in captured), Decimal("0.00"))

        pol_ev = await _policy_agent_fetch(bus, "payments", "APPLY_PAYMENTS_POLICY")

        duplicates = _find_duplicate_captures(captured)
        if duplicates:
            lines = [
                {
                    "reason_code": "DUPLICATE_CAPTURE_REFUND",
                    "amount_brl": float(_money(dup["payment_value"])),
                    "entity_id": str(dup["payment_reference"]),
                }
                for dup in duplicates
            ]
            draft = _build_output(
                case_id=cid,
                primary_issue="duplicate_charge",
                case_status="action_required",
                confidence=0.95,
                order_ids=[order_id],
                item_ids=item_ids,
                seller_ids=seller_ids,
                payment_references=pay_refs,
                cause_code="DUPLICATE_PAYMENT_CAPTURE",
                responsible_parties=[{"party_type": "payment_provider", "party_id": None}],
                evidence_refs=[
                    order_ref,
                    items_ev["evidence_ref"],
                    pay_ev["evidence_ref"],
                    pol_ev["evidence_ref"],
                ],
                refund_lines=lines,
                resolution_actions=["REFUND_DUPLICATE_CAPTURE"],
            )
            return _verify_and_finalize(draft, bus.book, known_entities, trace)

        if items and total_captured > expected_total + AMOUNT_TOLERANCE:
            overcharge = (total_captured - expected_total).quantize(TWO_DP, rounding=ROUND_HALF_UP)
            entity_id = pay_refs[0] if len(pay_refs) == 1 else order_id
            draft = _build_output(
                case_id=cid,
                primary_issue="payment_mismatch",
                case_status="action_required",
                confidence=0.95,
                order_ids=[order_id],
                item_ids=item_ids,
                seller_ids=seller_ids,
                payment_references=pay_refs,
                cause_code="PAYMENT_OVERCHARGE",
                responsible_parties=[{"party_type": "payment_provider", "party_id": None}],
                evidence_refs=[
                    order_ref,
                    items_ev["evidence_ref"],
                    pay_ev["evidence_ref"],
                    pol_ev["evidence_ref"],
                ],
                refund_lines=[
                    {
                        "reason_code": "PAYMENT_OVERCHARGE_REFUND",
                        "amount_brl": float(overcharge),
                        "entity_id": entity_id,
                    }
                ],
                resolution_actions=["ISSUE_PARTIAL_REFUND"],
            )
            return _verify_and_finalize(draft, bus.book, known_entities, trace)

        if len(captured) > 1 and items and abs(total_captured - expected_total) <= AMOUNT_TOLERANCE:
            draft = _build_output(
                case_id=cid,
                primary_issue="valid_split_payment",
                case_status="no_action",
                confidence=0.95,
                order_ids=[order_id],
                item_ids=item_ids,
                seller_ids=seller_ids,
                payment_references=pay_refs,
                cause_code="VALID_SPLIT_PAYMENT",
                responsible_parties=[{"party_type": "customer", "party_id": None}],
                evidence_refs=[
                    order_ref,
                    items_ev["evidence_ref"],
                    pay_ev["evidence_ref"],
                    pol_ev["evidence_ref"],
                ],
                resolution_actions=["EXPLAIN_SPLIT_PAYMENT"],
            )
            return _verify_and_finalize(draft, bus.book, known_entities, trace)

    # Step 2D: Delivery investigation (late_delivery_seller, late_delivery_logistics, unsupported)
    ship_ev = await _shipment_agent_check(bus, order_id)
    ship_data = ship_ev["data"]
    ship_ref = ship_ev["evidence_ref"]
    if ship_data.get("found", True) is False:
        draft = _build_output(
            case_id=cid,
            primary_issue="insufficient_evidence",
            case_status="needs_investigation",
            confidence=FALLBACK_CONFIDENCE,
            order_ids=[order_id],
            cause_code="SHIPMENT_NOT_FOUND",
            responsible_parties=[{"party_type": "unknown", "party_id": None}],
            evidence_refs=[order_ref, ship_ref],
            resolution_actions=["ESCALATE_TO_MANUAL_REVIEW"],
        )
        return _verify_and_finalize(draft, bus.book, known_entities, trace)

    shipment_id = str(ship_data.get("shipment_id") or "")
    shipment_ids = [shipment_id] if shipment_id else []

    # Check source conflict on delivered_at between order and shipment.
    data_conflicts: list[dict[str, Any]] = []
    extra_policy_refs: list[str] = []
    order_deliv_raw = order_data.get("order_delivered_customer_date")
    ship_deliv_raw = ship_data.get("delivered_at")
    if order_deliv_raw and ship_deliv_raw and order_deliv_raw != ship_deliv_raw:
        ds_pol_ev = await _policy_agent_fetch(
            bus, "data_sources", "RESOLVE_DELIVERY_DATE_CONFLICT"
        )
        extra_policy_refs.append(ds_pol_ev["evidence_ref"])
        data_conflicts.append(
            {
                "field": "delivered_at",
                "sources": ["order", "shipment"],
                "selected_source": "shipment",
                "resolution_code": "PREFER_SHIPMENT_AUTHORITATIVE",
            }
        )

    # Authoritative delivery date is shipment.delivered_at per data_sources policy.
    effective_deliv_dt = _parse_dt(ship_deliv_raw or order_deliv_raw)
    estimated_dt = _parse_dt(
        ship_data.get("estimated_delivery_date") or order_data.get("order_estimated_delivery_date")
    )

    if effective_deliv_dt is None or estimated_dt is None:
        draft = _build_output(
            case_id=cid,
            primary_issue="insufficient_evidence",
            case_status="needs_investigation",
            confidence=FALLBACK_CONFIDENCE,
            order_ids=[order_id],
            shipment_ids=shipment_ids,
            cause_code="MISSING_DELIVERY_DATES",
            responsible_parties=[{"party_type": "unknown", "party_id": None}],
            evidence_refs=[order_ref, ship_ref, *extra_policy_refs],
            data_conflicts=data_conflicts,
            resolution_actions=["ESCALATE_TO_MANUAL_REVIEW"],
        )
        return _verify_and_finalize(draft, bus.book, known_entities, trace)

    # Late delivery rule: compare calendar days (not time-of-day) for customer delivery.
    is_late = effective_deliv_dt.date() > estimated_dt.date()

    if not is_late:
        pol_ev = await _policy_agent_fetch(bus, "late_delivery", "APPLY_LATE_DELIVERY_POLICY")
        draft = _build_output(
            case_id=cid,
            primary_issue="unsupported_claim",
            case_status="no_action",
            confidence=0.95,
            order_ids=[order_id],
            shipment_ids=shipment_ids,
            cause_code="DELIVERED_ON_TIME_CLAIM_CONTRADICTED",
            responsible_parties=[{"party_type": "customer", "party_id": None}],
            evidence_refs=[order_ref, ship_ref, pol_ev["evidence_ref"], *extra_policy_refs],
            data_conflicts=data_conflicts,
            resolution_actions=["REJECT_UNSUPPORTED_CLAIM"],
        )
        return _verify_and_finalize(draft, bus.book, known_entities, trace)

    # Order is late -> fetch items for freight_value, seller_id, and latest shipping_limit_date.
    items_ev = await _order_agent_items(bus, order_id)
    items = items_ev["data"].get("items", [])
    item_ids = [str(it["item_id"]) for it in items if it.get("item_id")]
    seller_ids = sorted({str(it["seller_id"]) for it in items if it.get("seller_id")})
    total_freight = sum((_money(it["freight_value"]) for it in items), Decimal("0.00"))
    pol_ev = await _policy_agent_fetch(bus, "late_delivery", "APPLY_LATE_DELIVERY_POLICY")

    # Seller vs logistics responsibility: compare full timestamp (date AND time).
    handed_dt = _parse_dt(
        ship_data.get("handed_to_carrier_at") or order_data.get("order_delivered_carrier_date")
    )
    limit_dts = [
        dt for it in items if (dt := _parse_dt(it.get("shipping_limit_date"))) is not None
    ]
    latest_limit_dt = (
        max(limit_dts) if limit_dts else _parse_dt(ship_data.get("shipping_limit_date"))
    )

    seller_late = (
        handed_dt is not None and latest_limit_dt is not None and handed_dt > latest_limit_dt
    )
    confidence = 0.90 if data_conflicts else 0.95
    ev_refs = [
        order_ref,
        items_ev["evidence_ref"],
        ship_ref,
        pol_ev["evidence_ref"],
        *extra_policy_refs,
    ]
    refund_lines = [
        {
            "reason_code": "LATE_DELIVERY_FREIGHT_REFUND",
            "amount_brl": float(total_freight),
            "entity_id": order_id,
        }
    ]

    if seller_late:
        parties = (
            [{"party_type": "seller", "party_id": sid} for sid in seller_ids]
            if seller_ids
            else [{"party_type": "seller", "party_id": None}]
        )
        draft = _build_output(
            case_id=cid,
            primary_issue="late_delivery_seller",
            case_status="action_required",
            confidence=confidence,
            order_ids=[order_id],
            item_ids=item_ids,
            seller_ids=seller_ids,
            shipment_ids=shipment_ids,
            cause_code="SELLER_LATE_HANDOFF",
            responsible_parties=parties,
            evidence_refs=ev_refs,
            data_conflicts=data_conflicts,
            refund_lines=refund_lines,
            resolution_actions=["ISSUE_FREIGHT_REFUND"],
        )
    else:
        carrier_id = ship_data.get("carrier_id")
        draft = _build_output(
            case_id=cid,
            primary_issue="late_delivery_logistics",
            case_status="action_required",
            confidence=confidence,
            order_ids=[order_id],
            item_ids=item_ids,
            seller_ids=seller_ids,
            shipment_ids=shipment_ids,
            cause_code="CARRIER_DELIVERY_DELAY",
            responsible_parties=[{"party_type": "logistics_provider", "party_id": carrier_id}],
            evidence_refs=ev_refs,
            data_conflicts=data_conflicts,
            refund_lines=refund_lines,
            resolution_actions=["ISSUE_FREIGHT_REFUND"],
        )
    return _verify_and_finalize(draft, bus.book, known_entities, trace)
