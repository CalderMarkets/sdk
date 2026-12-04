"""Explicit synthetic public terms and receipts for offline examples only.

These fixtures exercise the client boundary; they do not witness hosted trading.
"""
import json
from calder_markets import to_wire
from calder_markets.types import PolicyTimed


def timed_configuration() -> PolicyTimed:
    return {"market_ref": {"symbol": "SOL-USD"}, "direction": "buy",
            "quantity": "0.1000", "limit_price": "100.0000", "slice_count": 2,
            "interval_seconds": 10}


def request_receipt(account="acct", task="ordinary_order", key="key", *,
                    operation="read", quantity="0.0100", worker="active"):
    terms = {"market_ref": {"symbol": "SOL-USD"}, "direction": "buy",
             "quantity": quantity, "limit_price": "100.0000", "order_placement": "limit"}
    if task == "timed":
        terms = {**timed_configuration(), "quantity": quantity}
    elif task == "market_making":
        terms = {"market_ref": {"symbol": "SOL-USD"}, "spread_fraction": "0.01",
                 "quantity_per_side": quantity, "profit_fraction": "0.02",
                 "price_ceiling": "110.0000", "inventory_base": "0.1000", "refresh_seconds": 10}
    elif task != "ordinary_order":
        raise ValueError("Selected synthetic task required")
    receipt = {"contract_version": 4, "task": task, "operation": operation,
               "account_id": account, "request_key": key,
               "references": {"client_order_id": "synthetic-original", "venue_order_id": None},
               "projection_issues": []}
    if operation in ("submit", "read"):
        receipt["submission"] = {"state": "acknowledged", "receipt": "creation_acknowledged"}
    if operation == "read":
        receipt.update(intent={"availability": "available", "terms": terms},
                       worker={"availability": "reported", "state": worker},
                       settlement={"risk_release": "not_confirmed", "exposure": "not_established"})
    elif operation == "stop":
        receipt.update(stop={"acknowledgement": "requested", "risk_release": "not_confirmed", "exposure": "not_established"},
                       settlement={"risk_release": "not_confirmed", "exposure": "not_established"})
    elif operation != "submit":
        raise ValueError("Selected synthetic operation required")
    return receipt


def stream_receipt(account="acct", task="ordinary_order", key="key", **kwargs):
    if task not in ("ordinary_order", "market_making"):
        raise ValueError("Selected synthetic stream task required")
    return {"contract_version": 4, "kind": "snapshot", "request": request_receipt(account, task, key, **kwargs)}


def connection_receipt(account="acct"):
    return {"contract_version": 4, "account_id": account, "verified": True,
            "agent_id": None, "observed_at": None}


def error_receipt(code="source_unavailable", next_action="contact_operator"):
    return {"error": {"code": code, "message": "Synthetic service decision", "next_action": next_action}}


def recovery_receipt(account, key, operation, receipt_id):
    result = {"receipt_id": receipt_id, "can_execute": False, "can_resend": False, "risk_release_safe": False}
    if operation == "capture":
        result["state"] = "captured"
    elif operation in ("attach", "read"):
        result.update(observer_id="00000000-0000-0000-0000-000000000001", attachment_digest="0" * 64)
        if operation == "read":
            result = {"attachment": result, "order_state": "open", "filled_base": "0.0000",
                      "filled_quote": "0.0000", "fees_usdc": "0.0000", "venue_trade_ids": []}
    elif operation == "stop":
        result["stop_requested"] = True
    else:
        raise ValueError("Selected synthetic recovery operation required")
    return {"contract_version": 4, "account_id": account, "request_key": key, "operation": operation,
            "references": {"receipt_id": receipt_id}, "result": result, "risk_release": "not_confirmed"}


def receipt_for(prepared, *, quantity="0.0100", worker="active", observations=None, references=None):
    """Scripted proof DATA bound to an explicit prepared operation, no I/O."""
    rendered = prepared.render()
    parts = rendered["path"].split("/")
    account = parts[3]
    if prepared.operation_id == "check_connection":
        return connection_receipt(account)
    if prepared.operation_id == "start_timed":
        return request_receipt(account, "timed", rendered["body"]["request_key"], operation="submit")
    if prepared.operation_id.endswith("_recovery"):
        return recovery_receipt(account, parts[5], parts[7], rendered["body"]["receipt_id"])
    result = request_receipt(account, parts[5], parts[6],
                           operation="stop" if prepared.operation_id == "stop_request" else "read",
                           quantity=quantity, worker=worker)
    if observations is not None:
        result["observations"] = observations
    if references is not None:
        result["references"] = references
    return result


def main():
    print(json.dumps(to_wire(timed_configuration()), indent=2))


if __name__ == "__main__":
    main()
