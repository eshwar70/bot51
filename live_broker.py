"""Verified Upstox intraday execution. Only a confirmed live runner instantiates this broker."""

import hashlib
import json
import os
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import datetime
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR
from pathlib import Path

from core import Blocked, INDEX, IST, durable, emit, finite, stamp, sync_directory


class PendingExecution(Blocked):
    """An external order may exist. Recover its durable intent before another submission."""


class ReconciliationError(Blocked):
    """The account and strategy disagree about ownership or quantity."""


class RejectedOrder(Blocked):
    """A definitive broker rejection before exchange acceptance."""


class UpstoxHTTP:
    def __init__(self, token, settings):
        self.token, self.settings = token, settings

    def request(self, method, path, params=None, body=None):
        host = "api-hft.upstox.com" if path.startswith("/v3/order/") else "api.upstox.com"
        url = "https://" + host + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        headers = {
            "Authorization": "Bearer " + self.token,
            "Accept": "application/json",
            "Content-Type": "application/json",
        }
        if self.settings["algo_name"] and method != "GET":
            headers["X-Algo-Name"] = self.settings["algo_name"]
        req = urllib.request.Request(
            url, method=method, headers=headers, data=json.dumps(body).encode() if body is not None else None
        )
        try:
            with urllib.request.urlopen(req, timeout=self.settings["http_timeout_seconds"]) as resp:
                data = json.load(resp)
        except urllib.error.HTTPError as exc:
            if method == "POST" and exc.code in (400, 401, 403, 404, 422):
                raise RejectedOrder(f"Upstox rejected the request (HTTP {exc.code})") from None
            raise PendingExecution(f"Upstox HTTP {exc.code} on {path}") from None
        except (OSError, ValueError) as exc:
            raise PendingExecution(f"Unconfirmed response on {path}") from exc
        if (
            not isinstance(data, dict)
            or data.get("status") not in ("success", "partial_success")
            or data.get("data") is None
        ):
            raise PendingExecution("Unconfirmed broker response on " + path)
        return data["data"]


class AccountLock:
    def __init__(self, identity):
        key = hashlib.sha256(identity.encode()).hexdigest()[:24]
        self.file = (Path(tempfile.gettempdir()) / ("winner51-" + key + ".lock")).open("a+b")
        try:
            if os.name == "nt":
                import msvcrt

                self.file.seek(0)
                msvcrt.locking(self.file.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl

                fcntl.flock(self.file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as exc:
            self.file.close()
            raise ReconciliationError("Another live runner owns this Upstox account") from exc

    def close(self):
        self.file.close()


TERMINAL = {"complete", "completed", "cancelled", "canceled", "rejected"}
PREFIX = "W51"


class LiveUpstoxBroker:
    def __init__(self, config, folder, token=None, transport=None):
        self.config, self.settings = config, config["execution"]
        self.folder = Path(folder)
        self.folder.mkdir(parents=True, exist_ok=True)
        self.path = self.folder / "live_intent.json"
        self.http = transport or UpstoxHTTP(token, self.settings)
        self.lock = None
        self.last_sync = float("-inf")

    def start(self):
        user = self.http.request("GET", "/v2/user/profile")["user_id"]
        self.lock = AccountLock(str(user))
        path = self.folder / "live_account.json"
        identity = hashlib.sha256(str(user).encode()).hexdigest()
        if path.exists() and json.loads(path.read_text())["account"] != identity:
            self.lock.close()
            raise ReconciliationError("Live wallet belongs to a different Upstox account")
        durable(path, {"account": identity})

    def close(self):
        if self.lock:
            self.lock.close()

    def orders(self):
        return self.http.request("GET", "/v2/order/retrieve-all")

    def positions(self):
        rows = self.http.request("GET", "/v2/portfolio/short-term-positions")
        return {p["instrument_token"]: int(p["quantity"]) for p in rows if p["product"] == "I"}

    def reconcile(self, position, candidate=None):
        orders = self.orders()
        keys = {o["instrument_token"] for o in orders if str(o.get("tag") or "").startswith(PREFIX)}
        if candidate:
            keys.add(candidate)
        if position:
            keys.add(position["key"])
        positions = self.positions()
        for key in keys:
            expected = position["quantity"] if position and position["key"] == key else 0
            if positions.get(key, 0) != expected:
                raise ReconciliationError("Broker/local position mismatch for " + key)
            if any(
                o["instrument_token"] == key
                and o.get("product") == "I"
                and o["status"].lower() not in TERMINAL
                for o in orders
            ):
                raise ReconciliationError("Unresolved account order for " + key)
        self.last_sync = time.monotonic()

    def quote(self, key, protect_spread=True):
        rows = self.http.request("GET", "/v2/market-quote/quotes", {"instrument_key": key})
        q = next((v for v in rows.values() if v["instrument_token"] == key), None)
        if not q:
            raise Blocked("Missing executable broker quote")
        try:
            age = (datetime.now(IST) - stamp(q["timestamp"])).total_seconds()
            buy, sell = q["depth"]["buy"][0], q["depth"]["sell"][0]
            bid, ask = finite(buy["price"]), finite(sell["price"])
            if not -self.config["quote_clock_skew_seconds"] <= age <= self.config["quote_max_age_seconds"]:
                raise Blocked("Stale broker quote")
            if not 0 < bid <= ask or (
                protect_spread and (ask - bid) / ask > self.config["max_spread_fraction"]
            ):
                raise Blocked("Broker spread protection")
            return bid, ask, int(buy["quantity"]), int(sell["quantity"])
        except (IndexError, KeyError, TypeError, ValueError) as exc:
            raise Blocked("Incomplete broker depth") from exc

    def slice_sizes(self, option, qty):
        lot = int(option["lot"])
        freeze = int(option.get("freeze_quantity") or 0)
        if lot <= 0 or qty <= 0 or qty % lot or freeze < lot:
            raise Blocked("Invalid executable lot, quantity or freeze metadata")
        local = min(self.settings["freeze_quantity"], self.settings["max_lots_per_slice"] * lot)
        cap = local if self.settings["auto_slice"] else min(local, freeze)
        cap = (cap // lot) * lot
        if cap < lot:
            raise Blocked("One lot exceeds configured slice limit")
        return [min(cap, qty - i) for i in range(0, qty, cap)]

    def limit_price(self, side, bid, ask, tick, buy_ceiling=None):
        tick = Decimal(str(finite(tick)))
        if tick <= 0:
            raise Blocked("Missing contract tick size")
        buf = Decimal(str(self.settings["limit_buffer_fraction"]))
        if side == "BUY":
            edge = Decimal(str(ask)) * (1 + buf)
            limit = (edge / tick).to_integral_value(rounding=ROUND_CEILING) * tick
            ceiling = Decimal(str(buy_ceiling))
            limit = min(limit, (ceiling / tick).to_integral_value(rounding=ROUND_FLOOR) * tick)
            if limit < Decimal(str(ask)):
                raise Blocked("Ask exceeds the budgeted marketable limit")
        else:
            edge = Decimal(str(bid)) * (1 - buf)
            limit = max(tick, (edge / tick).to_integral_value(rounding=ROUND_FLOOR) * tick)
        return float(limit)

    def execute(self, side, option, qty, position, context):
        if self.path.exists():
            raise PendingExecution("Recover outstanding live intent first")
        key = option["key"]
        if (
            option.get("underlying") != INDEX
            or not key.startswith("NSE_FO|")
            or option["kind"] not in ("CE", "PE")
        ):
            raise Blocked("Live execution requires a Nifty option from contract metadata")
        if side not in ("BUY", "SELL") or (
            side == "SELL" and (not position or position["key"] != key or qty > position["quantity"])
        ):
            raise Blocked("Invalid live side or strategy-owned quantity")
        self.reconcile(position, key)
        sizes = self.slice_sizes(option, qty)
        op = uuid.uuid4().hex[:22]
        native = bool(
            side == "SELL"
            and self.settings["native_risk_exit"]
            and context.get("reason") in ("ACCOUNT_RISK_EXIT", "SESSION_OR_KILL")
            and not position.get("native_exit_rejected")
            and len(position.get("entry_tags", [])) == 1
            and qty == position["original_quantity"]
            and stamp(position["entered"]).date() == stamp(context["time"]).date()
        )
        intent = dict(
            id=op,
            side=side,
            key=key,
            qty=qty,
            before=(position or {}).get("quantity", 0),
            context=context,
            native=native,
            parts=[],
        )
        durable(self.path, intent)
        for i, planned_size in enumerate([qty] if native else sizes):
            # No re-pricing without a fresh book. Unsent slices remain unfilled.
            try:
                bid, ask, bq, aq = self.quote(key)
                visible = aq if side == "BUY" else bq
                size = (
                    planned_size if native else min(planned_size, (visible // option["lot"]) * option["lot"])
                )
                if size <= 0:
                    raise Blocked("Insufficient fresh depth for one live lot")
                limit = self.limit_price(side, bid, ask, option["tick_size"], context.get("buy_ceiling"))
            except Blocked:
                break
            if side == "BUY":
                now = datetime.now(IST)
                age = (now - stamp(context["signal_created"])).total_seconds()
                if not (
                    0 <= age <= self.config["pending_ttl_seconds"]
                    and self.config["entry_start_clock"] <= now.strftime("%H:%M") < context["entry_end_clock"]
                ):
                    break
            part = dict(tag=PREFIX + op + str(i), size=size, price=limit, ids=[], status="dispatching")
            intent["parts"].append(part)
            durable(self.path, intent)
            try:
                if native:
                    data = self.http.request(
                        "POST",
                        "/v2/order/positions/exit",
                        {"tag": position["entry_tags"][0], "segment": "NSE_FO"},
                    )
                else:
                    body = dict(
                        quantity=size,
                        product="I",
                        validity=self.settings["validity"],
                        price=limit,
                        tag=part["tag"],
                        instrument_token=key,
                        order_type="LIMIT",
                        transaction_type=side,
                        disclosed_quantity=0,
                        trigger_price=0,
                        is_amo=False,
                        slice=self.settings["auto_slice"],
                    )
                    data = self.http.request("POST", "/v3/order/place", body=body)
                ids = data.get("order_ids") if isinstance(data, dict) else None
                if (
                    not isinstance(ids, list)
                    or not ids
                    or not all(isinstance(oid, str) and oid for oid in ids)
                    or len(set(ids)) != len(ids)
                ):
                    raise PendingExecution("Unconfirmed child order identifiers")
                part.update(ids=ids, status="accepted")
            except RejectedOrder:
                part["status"] = "rejected"
            durable(self.path, intent)
            self._verify_part(intent, part)
            if part.get("filled", 0) != planned_size:
                break
        return self.resolve()

    def _verify_part(self, intent, part):
        if part["status"] in ("verified", "rejected"):
            return
        if not part["ids"]:
            # After a lost acknowledgement never repeat the POST. Only the original tag can identify it.
            rows = [o for o in self.orders() if o.get("tag") == part["tag"]]
            if intent["native"] or sum(int(o["quantity"]) for o in rows) != part["size"]:
                raise PendingExecution(
                    "Submission outcome unknown. Retaining live intent for reconciliation."
                )
            part["ids"] = [o["order_id"] for o in rows]
            durable(self.path, intent)
        all_ids = [oid for child in intent["parts"] for oid in child["ids"]]
        if len(set(all_ids)) != len(all_ids):
            raise ReconciliationError("Order identifiers overlap across slices")
        deadline = time.monotonic() + self.settings["status_timeout_seconds"]
        while True:
            details = [
                self.http.request("GET", "/v2/order/details", {"order_id": oid}) for oid in part["ids"]
            ]
            for oid, row in zip(part["ids"], details):
                if (
                    row["order_id"] != oid
                    or row["instrument_token"] != intent["key"]
                    or row["product"] != "I"
                    or row["transaction_type"] != intent["side"]
                    or (not intent["native"] and row.get("tag") != part["tag"])
                ):
                    raise ReconciliationError("Broker child identity differs from its submitted intent")
            open_ids = [r["order_id"] for r in details if r["status"].lower() not in TERMINAL]
            if not open_ids:
                break
            if time.monotonic() >= deadline:
                for oid in open_ids:
                    self.http.request("DELETE", "/v3/order/cancel", {"order_id": oid})
                raise PendingExecution("Awaiting terminal status after cancel")
            time.sleep(self.settings["status_poll_seconds"])
        if sum(int(r["quantity"]) for r in details) != part["size"]:
            raise PendingExecution("Child order quantities are incomplete")
        quantity, value, filled_orders = 0, 0.0, 0
        times = []
        for row in details:
            filled, price = int(row["filled_quantity"]), finite(row["average_price"] or 0.0)
            if not 0 <= filled <= int(row["quantity"]) or (filled and price <= 0):
                raise ReconciliationError("Invalid verified fill")
            if filled and not intent["native"]:
                if (intent["side"] == "BUY" and price > part["price"] + 1e-8) or (
                    intent["side"] == "SELL" and price < part["price"] - 1e-8
                ):
                    raise ReconciliationError("Verified fill violates limit price")
            timestamp = row.get("exchange_timestamp") or row.get("order_timestamp")
            if filled and timestamp:
                try:
                    d = datetime.fromisoformat(timestamp)
                    times.append((d if d.tzinfo else d.replace(tzinfo=IST)).astimezone(IST).isoformat())
                except (TypeError, ValueError):
                    pass
            quantity += filled
            value += filled * price
            filled_orders += int(filled > 0)
        part.update(
            status="verified",
            filled=quantity,
            value=value,
            filled_orders=filled_orders,
            fill_time=max(times, default=None),
        )
        durable(self.path, intent)

    def resolve(self):
        intent = json.loads(self.path.read_text())
        for part in intent["parts"]:
            self._verify_part(intent, part)
        quantity = sum(p.get("filled", 0) for p in intent["parts"])
        value = sum(p.get("value", 0.0) for p in intent["parts"])
        expected = intent["before"] + (quantity if intent["side"] == "BUY" else -quantity)
        if self.positions().get(intent["key"], 0) != expected:
            raise PendingExecution("Awaiting verified post-order position")
        intent.update(
            fill_time=max((p["fill_time"] for p in intent["parts"] if p.get("fill_time")), default=None),
            filled=quantity,
            average=value / quantity if quantity else 0.0,
            fees=self.config["fee_per_side"] * sum(p.get("filled_orders", 0) for p in intent["parts"]),
        )
        return intent

    def acknowledge(self, intent):
        emit(self.folder / "live_execution.jsonl", intent)
        self.path.unlink()
        sync_directory(self.folder)
