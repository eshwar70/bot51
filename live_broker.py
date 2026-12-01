"""Verified Upstox intraday execution. Only a confirmed live runner instantiates this broker."""

import base64
import hashlib
import ipaddress
import json
import os
import re
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from email.utils import parsedate_to_datetime
from pathlib import Path

from core import (
    INDEX,
    IST,
    Blocked,
    affordable_lots,
    durable,
    emit,
    finite,
    entry_risk_budgets,
    stressed_stop_fraction,
    stamp,
    sync_directory,
)


class PendingExecution(Blocked):
    """An external order may exist. Recover its durable intent before another submission."""


class ReconciliationError(Blocked):
    """The account and strategy disagree about ownership or quantity."""


class RejectedOrder(Blocked):
    """A definitive broker rejection before exchange acceptance."""


@dataclass
class Response:
    status: int
    headers: dict
    envelope: dict

    def __post_init__(self):
        self.headers = {key.lower(): value for key, value in self.headers.items()}

    @property
    def errors(self):
        return self.envelope.get("errors") or []

    @property
    def codes(self):
        return {row.get("error_code") or row.get("errorCode") for row in self.errors if isinstance(row, dict)}

    @property
    def throttled(self):
        return self.status == 429 or "UDAPI10005" in self.codes


class BrokerHTTPError(PendingExecution):
    def __init__(self, path, response):
        self.response = response
        codes = ", ".join(sorted(filter(None, response.codes)))
        super().__init__(f"Upstox HTTP {response.status} {codes} on {path}")


class RateLimited(Blocked):
    """The local dispatcher has positively withheld this request."""


class OrderLimiter:
    """Shared rolling windows. Reserve before dispatch, persist across account runner restarts."""

    windows = ((1, 10), (60, 500), (1800, 2000))

    def __init__(self, path=None, clock=time.time):
        self.path, self.clock = path, clock
        self.lock = threading.RLock()
        state = json.loads(path.read_text()) if path and path.exists() else {}
        self.requests = state.get("requests", [])
        self.until = state.get("until", 0)
        self.backoff = state.get("backoff", 0)

    def save(self):
        if self.path:
            durable(self.path, dict(requests=self.requests, until=self.until, backoff=self.backoff))

    def reserve(self):
        with self.lock:
            now = self.clock()
            self.requests = [t for t in self.requests if t > now - 1800]
            until = self.until
            for span, limit in self.windows:
                if len(self.requests) >= limit:
                    until = max(until, self.requests[-limit] + span)
            if now < until:
                raise RateLimited(f"Order rate limit; retry in {until - now:.2f}s")
            self.requests.append(now)
            self.save()

    def throttled(self, header):
        with self.lock:
            now = self.clock()
            self.backoff = min(30, max(1, 2 * self.backoff))
            try:
                delay = max(0, finite(header))
            except (TypeError, ValueError, Blocked):
                try:
                    delay = max(0, parsedate_to_datetime(header).timestamp() - now)
                except (TypeError, ValueError, OverflowError):
                    delay = self.backoff
            self.until = max(self.until, now + delay)
            self.save()


class UpstoxHTTP:
    def __init__(self, token, settings):
        self.token, self.settings = token, settings

    def validate_daily_token(self, now):
        # The profile call authenticates the token. Its signed lifetime distinguishes daily trade credentials.
        try:
            _, payload, _ = self.token.split(".")
            claims = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
            expires = finite(claims["exp"])
            cutoff = now.replace(hour=3, minute=30, second=0, microsecond=0)
            if now >= cutoff:
                cutoff += timedelta(days=1)
            issued = finite(claims.get("iat", now.timestamp()))
            if not (
                issued <= now.timestamp() + 30
                and now.timestamp() < expires <= cutoff.timestamp() + 30
                and expires - issued <= 86430
            ):
                raise ValueError
        except (AttributeError, KeyError, TypeError, ValueError, Blocked):
            raise ReconciliationError("An authenticated daily order access token is required") from None

    def egress_ip(self):
        # The reflector only receives an unauthenticated HTTPS request.
        with urllib.request.urlopen(
            "https://api64.ipify.org", timeout=self.settings["http_timeout_seconds"]
        ) as resp:
            return ipaddress.ip_address(resp.read(65).decode().strip())

    def request(self, method, path, params=None, body=None):
        host = "api-hft.upstox.com" if path.startswith("/v3/order/") else "api.upstox.com"
        url = "https://" + host + path
        if params:
            url += "?" + urllib.parse.urlencode(params)
        headers = {
            "Authorization": "Bearer " + self.token,
            "Accept": "application/json",
            "Content-Type": "application/json",
            "Api-Version": "3.0" if path.startswith("/v3/") else "2.0",
        }
        if self.settings["algo_name"] and method != "GET":
            headers["X-Algo-Name"] = self.settings["algo_name"]
        req = urllib.request.Request(
            url, method=method, headers=headers, data=json.dumps(body).encode() if body is not None else None
        )
        try:
            try:
                resp = urllib.request.urlopen(req, timeout=self.settings["http_timeout_seconds"])
            except urllib.error.HTTPError as exc:
                resp = exc
            with resp:
                raw = resp.read()
                try:
                    payload = json.loads(raw)
                except (ValueError, UnicodeError):
                    payload = {"raw": raw.decode(errors="replace")}
                response = Response(resp.status, {k.lower(): v for k, v in resp.headers.items()}, payload)
        except (OSError, TimeoutError) as exc:
            raise PendingExecution("Unconfirmed response on " + path) from exc
        if not isinstance(response.envelope, dict):
            response.envelope = {"raw": response.envelope}
        if not 200 <= response.status < 300:
            raise BrokerHTTPError(path, response)
        return response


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
INDEX_SETTLE_SECONDS = 1.5
MANDATORY_EXITS = frozenset({
    "FORCE_EXIT_CLOCK", "FORCE_EXIT", "ACCOUNT_RISK_EXIT", "DAILY_LOSS", "CAPITAL_FLOOR",
    "DAILY_PROFIT_FLOOR", "PROFIT_FLOOR", "MAX_HOLD_EXIT", "EARLY_STALL_EXIT", "STALL_EXIT",
    "STOP", "STOP_LOSS", "BREAKEVEN_STOP", "TRAIL_STOP",
})


class LiveUpstoxBroker:
    def __init__(self, config, folder, token=None, transport=None):
        self.config, self.settings = config, config["execution"]
        self.folder = Path(folder)
        self.folder.mkdir(parents=True, exist_ok=True)
        self.path = self.folder / "live_intent.json"
        self.exit_path = self.folder / "live_priority_exit.json"
        self.cancel_path = self.folder / "live_cancellations.json"
        self.http = transport or UpstoxHTTP(token, self.settings)
        self.lock = None
        self.last_sync = float("-inf")
        self.limiter = OrderLimiter()
        self.available_cash = None
        self.day_charges = self.charge_gap = 0.0
        self.fee_ledger = {}
        self.fill_orders = {}
        self.charge_path = self.folder / "live_charge_evidence.json"
        self.trade_evidence = json.loads(self.charge_path.read_text()) if self.charge_path.exists() else {}
        self.last_evidence = {}
        self.ready = False
        self.flat_verified = False
        self.entry_halt = None
        self.entry_allowed = lambda: True
        self.exposure = []
        self.strategy_tags = set()
        self.owned_ids = set()
        self.filled_tags = set()
        self.completed = {}
        self.spent_buy_signals = set()  # Rebuilt from ambiguous attempts in the execution journal.
        self.offset_sales = {}

    @property
    def unresolved_buy_intent(self):
        return self.path.exists() and json.loads(self.path.read_text())["side"] == "BUY"

    def alert(self, reason, exposure=None):
        event = dict(
            time=datetime.now(IST).isoformat(),
            severity="CRITICAL",
            reason=str(reason),
            exposure=self.exposure if exposure is None else exposure,
        )
        emit(self.folder / "live_alerts.jsonl", event)
        print("CRITICAL Winner51", json.dumps(event), file=sys.stderr, flush=True)

    def _request(self, method, path, params=None, body=None, *, before_send=None):
        mutation = method in ("POST", "PUT", "DELETE", "PATCH") and "/order/" in path
        if mutation:
            self.flat_verified = False
            self.limiter.reserve()
            if before_send:
                before_send()
        try:
            result = self.http.request(method, path, params, body)
            if not isinstance(result, Response):
                # An injected transport may implement the decoded data interface.
                result = Response(200, {}, {"status": "success", "data": result})
            if 200 <= result.status < 300 and result.envelope.get("status") != "error" and result.throttled:
                self.limiter.throttled(result.headers.get("retry-after"))
            if 200 <= result.status < 300 and result.envelope.get("status") == "partial_success":
                if "UDAPI1154" in result.codes:
                    self.ready = False
                    self.entry_halt = "UDAPI1154 static IP rejected a child order"
                    self.alert(self.entry_halt)
            if result.status >= 400 or result.envelope.get("status") == "error":
                raise BrokerHTTPError(path, result)
            if mutation and self.limiter.backoff and not result.throttled:
                self.limiter.backoff = 0
                self.limiter.save()
            return result
        except BrokerHTTPError as exc:
            res = exc.response
            if res.throttled:
                self.limiter.throttled(res.headers.get("retry-after"))
            if "UDAPI1154" in res.codes:
                self.ready = False
                self.entry_halt = str(exc)
                self.alert(exc)
            raise
        except OSError as exc:
            raise PendingExecution("Unconfirmed response on " + path) from exc

    def _get(self, path, params=None):
        response = self._request("GET", path, params)
        if response.envelope.get("status") != "success" or response.envelope.get("data") is None:
            raise PendingExecution("Unconfirmed broker data on " + path)
        return response.envelope["data"]

    def reported_charges(self, day):
        start = day.year if day.month >= 4 else day.year - 1
        date_arg = day.strftime("%d-%m-%Y")
        report = self._get(
            "/v2/trade/profit-loss/charges",
            dict(
                segment="FO",
                from_date=date_arg,
                to_date=date_arg,
                financial_year=f"{start % 100:02d}{(start + 1) % 100:02d}",
            ),
        )
        charges = finite(report["charges_breakdown"]["total"])
        if charges < 0:
            raise ReconciliationError("Invalid reported account charges")
        return charges

    def refresh_funds(self):
        self.available_cash = None
        data = self._get("/v3/user/get-funds-and-margin")
        self.available_cash = finite(data["available_to_trade"]["cash_available_to_trade"]["total"])
        day = datetime.now(IST).date()
        self.day_charges = self.reported_charges(day)
        booked = sum(fees for date, fees in self.fee_ledger.values() if date == day.isoformat())
        self.charge_gap = max(0.0, self.day_charges - booked)
        return self.available_cash

    def start(self):
        self.ready = self.flat_verified = False
        try:
            profile = self._get("/v2/user/profile")
            user = str(profile.get("user_id") or "")
            if not user:
                raise ReconciliationError("Missing authenticated account identity")
            self.lock = AccountLock(user)
            identity = hashlib.sha256(user.encode()).hexdigest()
            path = self.folder / "live_account.json"
            if path.exists() and json.loads(path.read_text())["account"] != identity:
                raise ReconciliationError("Live wallet belongs to a different Upstox account")
            durable(path, {"account": identity})
            state_dir = Path(os.environ.get("XDG_STATE_HOME") or Path.home() / ".local/state") / "winner51"
            state_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            self.limiter = OrderLimiter(state_dir / (identity + ".rate.json"))
            self.load_ownership()
            self.verify_startup_inventory()
            self.http.validate_daily_token(datetime.now(IST))
            if not (
                profile.get("is_active") is True
                and "NFO" in profile.get("exchanges", [])
                and "I" in profile.get("products", [])
                and "LIMIT" in profile.get("order_types", [])
            ):
                raise ReconciliationError("Daily token lacks active NFO, intraday or LIMIT entitlement")
            ips = self._get("/v2/user/ip")
            registered = {ipaddress.ip_address(ips[k]) for k in ("primary_ip", "secondary_ip") if ips.get(k)}
            if ipaddress.ip_address(self.http.egress_ip()) not in registered:
                raise ReconciliationError("Order egress IP differs from the registered static IPs")
            # Read-only reachability on the actual HFT route; never use a test order.
            try:
                self._request("OPTIONS", "/v3/order/place")
            except BrokerHTTPError as exc:
                if exc.response.status != 405 or "POST" not in exc.response.headers.get("allow", "").upper():
                    raise
            self.refresh_funds()
            self.entry_halt = None
            self.ready = True
        except Exception as exc:
            self.entry_halt = str(exc)
            if not self.exposure and isinstance(exc, BrokerHTTPError) and "UDAPI1154" in exc.response.codes:
                try:
                    self.inventory()
                except Blocked:
                    local = self.folder / "live_state.json"
                    held = json.loads(local.read_text()).get("position") if local.exists() else None
                    self.exposure = [{"unverified_local_position": held, "broker_inventory": "unavailable"}]
            self.alert(exc)
            self.close()
            raise

    def close(self):
        self.ready = self.flat_verified = False
        if self.lock:
            self.lock.close()
            self.lock = None

    def load_ownership(self):
        history = self.folder / "live_execution.jsonl"
        if history.exists():
            with history.open() as records:
                for line in records:
                    self.remember(json.loads(line))
        for path in (self.path, self.exit_path):
            if path.exists():
                self.remember(json.loads(path.read_text()))

    def remember(self, intent):
        if intent.get("complete", "filled" in intent) and "filled" in intent:
            sign = 1 if intent["side"] == "BUY" else -1
            self.completed[intent["id"]] = (intent["key"], sign * intent["filled"])
            if intent.get("offsets_buy"):
                self.offset_sales[intent["id"]] = (intent["offsets_buy"], intent["filled"])
        if intent.get("fill_time") and "fees" in intent:
            self.fee_ledger[intent["id"]] = (stamp(intent["fill_time"]).date().isoformat(), intent["fees"])
        parts = intent.get("parts", [])
        if intent["side"] == "BUY" and any(
            p.get("ambiguous_ack") or p.get("recovered_by_tag") or p.get("nonacceptance_polls")
            or "retry_not_before" in p for p in parts
        ):
            created = intent.get("context", {}).get("signal_created")
            if created:
                self.spent_buy_signals.add((intent["key"], stamp(created)))
        for part in parts:
            if part.get("fill_time"):
                day = stamp(part["fill_time"]).date().isoformat()
                for oid, fill in part.get("fills", {}).items():
                    self.fill_orders[oid] = (day, intent["key"], intent["side"], fill["filled"])
            self.strategy_tags.add(part["tag"])
            self.owned_ids.update(part["ids"])
            if intent["side"] == "BUY" and part.get("filled", 0) > 0:
                self.filled_tags.add(part["tag"])

    def orders(self):
        return self._get("/v2/order/retrieve-all")

    def _buy_history(self, tag):
        try:
            rows = self._get("/v2/order/history", {"tag": tag})
        except BrokerHTTPError as exc:
            if exc.response.status in (400, 404) and exc.response.codes == {"UDAPI100010"}:
                return []  # A valid tag lookup with no indexed order yet.
            raise
        if not isinstance(rows, list):
            raise PendingExecution("Incomplete buy order history")
        return rows

    def position_rows(self):
        return self._get("/v2/portfolio/short-term-positions")

    def positions(self):
        net = {}
        for row in self.position_rows():
            if row["product"] == "I":
                key = row["instrument_token"]
                net[key] = net.get(key, 0) + int(row["quantity"])
        return net

    def charge_settlement(self, settled_days):
        """At most one historical lookup or trade-ID capture per cycle, plus one matched charge report."""
        today = datetime.now(IST).date().isoformat()
        now = time.monotonic()
        # Capture exchange trade IDs while the order-trades endpoint still serves that session.
        missing = [
            oid
            for oid, (day, _, _, _) in self.fill_orders.items()
            if oid not in self.trade_evidence and now - self.last_evidence.get(oid, -float("inf")) >= 60
        ]
        if missing:
            oid = min(missing, key=lambda k: self.last_evidence.get(k, -float("inf")))
            self.last_evidence[oid] = now
            day, key, side, count = self.fill_orders[oid]
            rows = self._get("/v2/order/trades", {"order_id": oid})
            if rows and all(
                r["order_id"] == oid
                and r["instrument_token"] == key
                and r["transaction_type"] == side
                and r.get("trade_id")
                and int(r["quantity"]) > 0
                for r in rows
            ):
                trades = {str(r["trade_id"]): int(r["quantity"]) for r in rows}
                if len(trades) == len(rows) and sum(trades.values()) == count:
                    self.trade_evidence[oid] = trades
                    durable(self.charge_path, self.trade_evidence)
            return None
        days = {
            day
            for day, _ in self.fee_ledger.values()
            if day < today
            and day not in settled_days
            and now - self.last_evidence.get(day, -float("inf")) >= 300
        }
        if not days:
            return None
        day = min(days, key=lambda d: self.last_evidence.get(d, -float("inf")))
        self.last_evidence[day] = now
        oids = [oid for oid, (d, _, _, _) in self.fill_orders.items() if d == day]
        if not oids or any(oid not in self.trade_evidence for oid in oids):
            return None
        owned = sorted(
            (tid, qty, self.fill_orders[oid][2])
            for oid in oids
            for tid, qty in self.trade_evidence[oid].items()
        )
        response = self._request(
            "GET",
            "/v2/charges/historical-trades",
            {"start_date": day, "end_date": day, "segment": "FO", "page_number": 1, "page_size": 5000},
        )
        rows = response.envelope.get("data") or []
        page = (response.envelope.get("meta_data") or response.envelope.get("metadata") or {}).get("page", {})
        if page.get("total_pages") != 1 or page.get("total_records") != len(rows):
            return None
        if any(row.get("trade_date") != day or row.get("segment") != "FO" for row in rows):
            return None
        archive = sorted((str(r["trade_id"]), int(r["quantity"]), r["transaction_type"]) for r in rows)
        if archive != owned:
            return None
        actual = self.reported_charges(datetime.fromisoformat(day).date())
        if actual <= 0:
            return None
        reserved = sum(amount for d, amount in self.fee_ledger.values() if d == day)
        return dict(day=day, actual=actual, reserved=reserved, adjustment=round(reserved - actual, 2))

    def verify_startup_inventory(self):
        orders, rows = self.inventory()
        state = self.folder / "live_state.json"
        backup = self.folder / "live_wallet_checkpoint.json"
        wallet = (
            json.loads((state if state.exists() else backup).read_text())
            if state.exists() or backup.exists()
            else {}
        )
        intent = json.loads(self.path.read_text()) if self.path.exists() else {}
        if not wallet and intent:
            wallet = intent.get("wallet_before") or {}
        pos = wallet.get("position") or {}
        tags = set(pos.get("entry_tags", []))
        verified_pos = bool(tags and tags <= self.filled_tags)
        for row in orders:
            if self.nifty(row) and row["status"].lower() not in TERMINAL and not self.owns(row):
                raise ReconciliationError(f"Unowned working order: {self.exposure}")
        intraday = {}
        for row in rows:
            key, qty = row["instrument_token"], int(row["quantity"])
            if not qty or not self.nifty(row):
                continue
            owned = verified_pos and key == pos.get("key")
            pending = key == intent.get("key")
            if row["product"] != "I" or not (owned or pending):
                raise ReconciliationError(f"Unowned broker exposure: {self.exposure}")
            intraday[key] = intraday.get(key, 0) + qty
        if pos and not verified_pos:
            raise ReconciliationError(f"Missing durable entry ownership: {self.exposure}")
        external = {}
        for row in orders:
            key = row["instrument_token"]
            if key in intraday and row["product"] == "I" and not self.owns(row):
                count = int(row.get("filled_quantity") or 0)
                external[key] = external.get(key, 0) + (count if row["transaction_type"] == "BUY" else -count)
        if any(external.values()):
            raise ReconciliationError(
                f"Untagged fills contribute to open exposure: {external}; inventory {self.exposure}"
            )
        if not intent and pos and intraday.get(pos["key"], 0) != pos["quantity"]:
            raise ReconciliationError(f"Startup position mismatch: {self.exposure}")
        if intent:
            active = [intent]
            if self.exit_path.exists():
                active.append(json.loads(self.exit_path.read_text()))
            net = sum(q for key, q in self.completed.values() if key == intent["key"])
            for live in active:
                if live["id"] in self.completed:
                    if not any(p.get("nonacceptance_polls") or p.get("throttle_rejection") for p in live["parts"]):
                        continue
                    # This journal still exists. Include a late order even if the wallet already
                    # saved a zero fill before a crash interrupted acknowledgement.
                    net -= self.completed[live["id"]][1]
                direction = 1 if live["side"] == "BUY" else -1
                for part in live["parts"]:
                    by_id = {
                        row["order_id"]: row
                        for row in orders
                        if row["order_id"] in part["ids"]
                        or (not live.get("native") and row.get("tag") == part["tag"])
                    }
                    for oid in part["ids"]:
                        if oid not in by_id:
                            by_id[oid] = self._get("/v2/order/details", {"order_id": oid})
                    if any(
                        row["instrument_token"] != live["key"]
                        or row["product"] != "I"
                        or row["transaction_type"] != live["side"]
                        for row in by_id.values()
                    ):
                        raise ReconciliationError(f"Startup child identity mismatch: {self.exposure}")
                    net += direction * sum(int(row["filled_quantity"]) for row in by_id.values())
            # A position can be indexed before its order. Admit only bounded, unbooked exposure
            # into recovery. The buy journal continues to inhibit entries until tagged fills agree.
            unindexed = sum(
                p["size"] - p.get("filled", 0) for p in intent["parts"]
                if p.get("unknown_residual") or p.get("nonacceptance_polls") or p.get("throttle_rejection")
                or (not p["ids"] and p["status"] == "dispatching")
            )
            ahead = intraday.get(intent["key"], 0) - net
            if ahead and not (intent["side"] == "BUY" and 0 < ahead <= unindexed):
                raise ReconciliationError(
                    f"Open quantity lacks matching order and intent evidence: {self.exposure}"
                )
            curr = intraday.get(intent["key"], 0)
            start = intent["before"]
            end = start + (intent["qty"] if intent["side"] == "BUY" else -intent["qty"])
            if not min(end, start) <= curr <= max(end, start):
                raise ReconciliationError(f"Exposure outside durable order bounds: {self.exposure}")
        if not intent and pos:
            ledger_net = sum(qty for key, qty in self.completed.values() if key == pos["key"])
            if ledger_net != pos["quantity"]:
                raise ReconciliationError(f"Durable fills disagree with the wallet: {self.exposure}")
        if (
            not intent
            and not pos
            and any(
                sum(q for k, q in self.completed.values() if k == key)
                for key in {k for k, _ in self.completed.values()}
            )
        ):
            raise ReconciliationError(f"Durable fills indicate missing local exposure: {self.exposure}")
        if not state.exists() and wallet:
            # The checkpoint is account-bound in this locked directory. resolve() subsequently requires
            # matching child identities, fills and broker net before booking any in-flight differences.
            durable(state, wallet)
        elif not state.exists() and (intent or self.owned_ids):
            raise ReconciliationError(f"Live wallet missing for durable execution history: {self.exposure}")

    def owns(self, row):
        return row.get("order_id") in self.owned_ids or row.get("tag") in self.strategy_tags

    @staticmethod
    def nifty(row):
        key = row["instrument_token"]
        if not key.startswith("NSE_FO|"):
            return False
        underlying = row.get("underlying_key") or row.get("underlying_symbol")
        if underlying:
            return underlying in (INDEX, "NIFTY", "NIFTY 50")
        symbol = row.get("trading_symbol") or row.get("tradingsymbol")
        # Unknown NSE_FO instruments are surfaced until positively identified.
        return not symbol or bool(re.match(r"^NIFTY(?=\d|\s|[-_]|$)", symbol, re.I))

    def inventory(self):
        orders = self.orders()
        positions = self.position_rows()
        self.exposure = [
            {
                k: row.get(k)
                for k in (
                    "instrument_token",
                    "trading_symbol",
                    "product",
                    "quantity",
                    "order_id",
                    "tag",
                    "status",
                )
            }
            for row in positions + orders
            if self.nifty(row)
            and (str(row.get("status", "")).lower() not in TERMINAL)
            and (row.get("order_id") or int(row["quantity"]))
        ]
        return orders, positions

    def reconcile(self, position, candidate=None, *, funds=True, pending_buy=None):
        self.flat_verified = False
        orders, positions = self.inventory()
        key = (position or {}).get("key")
        expected = (position or {}).get("quantity", 0)
        rows = [
            p
            for p in positions
            if int(p["quantity"]) and (self.nifty(p) or p["instrument_token"] in (key, candidate))
        ]
        working = [
            o
            for o in orders
            if o["status"].lower() not in TERMINAL
            and (self.nifty(o) or self.owns(o) or o["instrument_token"] in (key, candidate))
        ]
        if pending_buy:
            tags = {p["tag"] for p in pending_buy["parts"]}
            working = [
                o
                for o in working
                if not (
                    o.get("tag") in tags
                    and o["instrument_token"] == pending_buy["key"]
                    and o["transaction_type"] == "BUY"
                    and o["product"] == "I"
                )
            ]
        actual = sum(int(p["quantity"]) for p in rows if p["product"] == "I" and p["instrument_token"] == key)
        if (
            working
            or actual != expected
            or any(p["instrument_token"] != key or p["product"] != "I" for p in rows)
        ):
            self.entry_halt = "Broker/local exposure mismatch"
            self.alert(self.entry_halt)
            raise ReconciliationError(f"{self.entry_halt}: {self.exposure}")
        if funds:
            self.refresh_funds()
        cancellation_pending = self.cancel_path.exists() and json.loads(self.cancel_path.read_text())
        self.flat_verified = not (
            rows
            or working
            or position
            or self.path.exists()
            or self.exit_path.exists()
            or cancellation_pending
        )
        self.last_sync = time.monotonic()
        return orders

    def quote(self, key, protect_spread=True):
        rows = self._get("/v2/market-quote/quotes", {"instrument_key": key})
        if not isinstance(rows, dict):
            raise Blocked("Incomplete broker quote response")
        q = next((v for v in rows.values() if isinstance(v, dict) and v.get("instrument_token") == key), None)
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
            self.last_quote_time = stamp(q["timestamp"])
            return bid, ask, int(buy["quantity"]), int(sell["quantity"])
        except (IndexError, KeyError, OverflowError, TypeError, ValueError) as exc:
            raise Blocked("Incomplete broker depth") from exc

    def freeze_cap(self, option):
        lot = int(option["lot"])
        freeze = int(option.get("freeze_quantity") or 0)
        if lot <= 0 or freeze < lot:
            raise Blocked("Invalid executable lot, quantity or freeze metadata")
        local = min(self.settings["freeze_quantity"], self.settings["max_lots_per_slice"] * lot)
        cap = min(local, freeze, 1755, 27 * lot)
        cap = (cap // lot) * lot
        if cap < lot:
            raise Blocked("One lot exceeds configured slice limit")
        return cap

    def slice_sizes(self, option, qty):
        cap = self.freeze_cap(option)
        if qty <= 0 or qty % int(option["lot"]):
            raise Blocked("Executable quantity must contain whole contract lots")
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

    def charge_estimate(self, key, side, quantity, price):
        result = self._get(
            "/v2/charges/brokerage",
            dict(instrument_token=key, transaction_type=side, product="I", quantity=quantity, price=price),
        )
        return max(self.config["fee_per_side"], finite(result["charges"]["total"]))

    def reserve_buy(self, option, sizes, context):
        c = self.config
        wallet = self.folder / "live_state.json"
        state = json.loads(wallet.read_text()) if wallet.exists() else {}
        cash = state.get("cash", c["initial_wallet"])
        if self.available_cash is None:
            raise RejectedOrder("Broker cash is unavailable for buy sizing")
        equity = min(cash - self.charge_gap, self.available_cash)
        capital, stop_budget = entry_risk_budgets(
            c, state, equity, planned_risk=context.get("planned_risk"),
            premium_fraction=context.get("premium_fraction"),
        )
        ceiling = finite(context["buy_ceiling"])
        if ceiling <= 0:
            raise RejectedOrder("Invalid buy ceiling")
        loss_fraction = stressed_stop_fraction(c, context["stop_fraction"])
        estimates = {}
        for size in set(sizes):
            estimates[size] = {
                side: self.charge_estimate(option["key"], side, size, ceiling) for side in ("BUY", "SELL")
            }
        fees = sum(Decimal(str(fee)) for size in sizes for fee in estimates[size].values())
        quantity = sum(sizes)
        lot = int(option["lot"])
        if quantity > lot * affordable_lots(ceiling, lot, fees, capital, stop_budget, loss_fraction):
            premium = Decimal(str(ceiling)) * quantity
            raise RejectedOrder(
                f"Buy outlay {premium + fees:.2f} against capital headroom {capital:.2f}, "
                f"stressed loss {premium * loss_fraction + fees:.2f} against stop-risk headroom {stop_budget:.2f}"
            )
        return estimates

    def guard_buy(self, context):
        now = datetime.now(IST)
        clock = now.strftime("%H:%M")
        age = (now - stamp(context["signal_created"])).total_seconds()
        if (
            not self.ready
            or self.entry_halt
            or not self.entry_allowed()
            or (self.folder / "STOP").exists()
            or clock >= self.config["force_exit_clock"]
            or not self.config["entry_start_clock"] <= clock < context["entry_end_clock"]
            or not 0 <= age <= self.config["pending_ttl_seconds"]
        ):
            raise RejectedOrder("Local entry latch withheld the buy")

    def _order_terms(self, side, option, planned, context, protected_retry):
        """Return the locally executable child, or use protection for a mandatory sell."""
        mandatory = side == "SELL" and context.get("reason") in MANDATORY_EXITS
        bid = None
        if not protected_retry:
            try:
                bid, ask, bid_qty, ask_qty = self.quote(option["key"], protect_spread=False)
            except ReconciliationError:
                raise
            except Blocked:
                if not mandatory:
                    raise
            else:
                visible = ask_qty if side == "BUY" else bid_qty
                lot = int(option["lot"])
                size = min(planned, (visible // lot) * lot)
                if size >= lot and (ask - bid) / ask <= min(0.02, self.config["max_spread_fraction"]):
                    try:
                        price = self.limit_price(
                            side, bid, ask, option.get("tick_size"), context.get("buy_ceiling")
                        )
                        return size, price, bid, False
                    except (Blocked, TypeError, ValueError):
                        pass
        if mandatory:
            return planned, 0, bid, True
        return None

    def execute(self, side, option, qty, position, context):
        parent = None
        if self.exit_path.exists():
            raise PendingExecution("Recover priority liquidation first")
        if self.path.exists():
            parent = json.loads(self.path.read_text())
            if (
                side != "SELL"
                or parent["side"] != "BUY"
                or parent["key"] != option["key"]
                or context.get("offsets_buy") != parent["id"]
            ):
                if parent["side"] == "BUY":
                    raise PendingExecution("unresolved_buy_intent: recover the journal before another buy")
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
        if side == "BUY":
            if position:
                raise RejectedOrder("A strategy position is already open")
            if (key, stamp(context["signal_created"])) in self.spent_buy_signals:
                raise RejectedOrder("Buy signal already submitted")
            self.guard_buy(context)
        prior_orders = self.reconcile(position, key, funds=(side == "BUY"), pending_buy=parent)
        sizes = self.slice_sizes(option, qty)
        estimates = self.reserve_buy(option, sizes, context) if side == "BUY" else {}
        op = uuid.uuid4().hex[:22]
        intent = dict(
            id=op,
            side=side,
            key=key,
            qty=qty,
            before=(position or {}).get("quantity", 0),
            context=context,
            native=False,
            prior_order_ids=[o["order_id"] for o in prior_orders if o["instrument_token"] == key],
            parts=[],
        )
        if parent:
            intent.update(offsets_buy=parent["id"], parent_filled_at_submit=parent.get("filled", 0))
        wallet = self.folder / "live_state.json"
        if wallet.exists():
            intent["wallet_before"] = json.loads(wallet.read_text())
        if estimates:
            context["sell_fee_reserve"] = max(x["SELL"] for x in estimates.values())
        self.flat_verified = False
        durable(self.journal(intent), intent)
        protected_retry = side == "SELL" and context.get("reason") in MANDATORY_EXITS and (
            (position or {}).get("retry_exit_at_market") or context.get("unavailable_exit_quote")
        )

        def guard_dispatch():
            if side == "BUY":
                self.guard_buy(context)
            elif datetime.now(IST) >= stamp(context["time"]).replace(
                hour=15, minute=30, second=0, microsecond=0
            ):
                raise RejectedOrder("Intraday sell withheld after the session close")

        for index, planned in enumerate(sizes):
            try:
                terms = self._order_terms(side, option, planned, context, protected_retry)
            except Blocked:
                if intent["parts"]:
                    break
                raise
            if not terms:
                break
            size, price, bid, market = terms
            if market:
                remaining = intent["before"] - sum(p.get("filled", 0) for p in intent["parts"])
                if size > remaining or self.positions().get(key, 0) != remaining:
                    raise PendingExecution("Awaiting confirmed net residual before protected sale")
            part = dict(
                tag=PREFIX + op + str(index),
                size=size,
                price=price,
                ids=[],
                rejected=[],
                market=market,
                status="dispatching",
                sent_at=self.limiter.clock(),
                bid=bid,
            )
            if side == "BUY":
                part["fee_reserve"] = estimates[planned]["BUY"]
            else:
                # An unavailable charge service must never prevent a protective sale.
                part["fee_reserve"] = (position or {}).get("sell_fee_reserve", self.config["fee_per_side"])
            intent["parts"].append(part)
            self.remember(intent)
            durable(self.journal(intent), intent)
            body = dict(
                quantity=size,
                product="I",
                validity=self.settings["validity"],
                price=price,
                tag=part["tag"],
                instrument_token=key,
                order_type="MARKET" if market else "LIMIT",
                transaction_type=side,
                disclosed_quantity=0,
                trigger_price=0,
                is_amo=False,
                slice=False,
            )
            if market:
                body["market_protection"] = -1
            try:
                response = self._request(
                    "POST",
                    "/v3/order/place",
                    body=body,
                    before_send=guard_dispatch,
                )
                self.record_ack(part, response)
            except (RateLimited, RejectedOrder) as exc:
                part.update(status="rejected", rejected=[{"quantity": size, "local": str(exc)}])
            except BrokerHTTPError as exc:
                res = exc.response
                self.record_ack(part, res)
                if not res.throttled and (
                    not part["ids"]
                    and res.status in (400, 401, 403, 422)
                    and res.envelope.get("status") == "error"
                    and res.codes
                ):
                    part.update(status="rejected", rejected=res.errors)
                if self.entry_halt:
                    self.alert(exc, self.exposure)
            except PendingExecution:
                part["ambiguous_ack"] = True
                durable(self.journal(intent), intent)
                if len(intent["parts"]) == 1:
                    raise
                break
            if part["status"] == "dispatching":
                part["ambiguous_ack"] = True
            durable(self.journal(intent), intent)
            self._verify_part(intent, part)
            if part["status"] == "dispatching" and not any(p.get("filled") for p in intent["parts"]):
                raise PendingExecution(f"Unconfirmed {side} awaiting broker evidence")
            if part["status"] == "accepted" and not any(p.get("filled") for p in intent["parts"]):
                raise PendingExecution("Awaiting terminal status after cancel or dispatch")
            if part.get("filled") != planned or part["status"] != "verified":
                break
        return self.resolve(self.journal(intent))

    def record_ack(self, part, response):
        data = response.envelope.get("data")
        if isinstance(data, list):
            ids = [r.get("order_id") for r in data if isinstance(r, dict)]
        elif isinstance(data, dict):
            ids = data.get("order_ids") or ([data["order_id"]] if data.get("order_id") else [])
        else:
            ids = []
        if (
            not isinstance(ids, list)
            or any(not isinstance(x, str) or not x for x in ids)
            or len(set(ids)) != len(ids)
        ):
            raise PendingExecution("Invalid child order identifiers")
        part.update(
            ids=ids,
            http_status=response.status,
            errors=response.errors,
            retry_after=response.headers.get("retry-after"),
            status="accepted" if ids else "dispatching",
        )
        if response.status == 207 or response.envelope.get("status") == "partial_success":
            part["rejected"] = [
                error for error in response.errors if response.status != 429
                and (error.get("error_code") or error.get("errorCode")) != "UDAPI10005"
            ]
            summary = response.envelope.get("summary") or {}
            part["summary"] = summary
            if (
                not ids
                and part["rejected"]
                and summary.get("success") == 0
                and summary.get("total") == len(part["rejected"])
                and summary.get("error", 0) + summary.get("payload_error", 0) == len(part["rejected"])
            ):
                part["status"] = "rejected"
        if response.throttled:
            part["retry_not_before"] = self.limiter.until
            if not ids:
                part["status"] = "dispatching"

    def _reset_empty_poll(self, intent, part):
        if part.pop("empty_poll_at", None) is None:
            return
        if part.pop("nonacceptance_polls", None):
            part.pop("confirmed_net", None)
            part.pop("residual_absent", None)
            part["rejected"] = [r for r in part["rejected"] if not r.get("confirmed_by_polls")]
            part.update(
                status="accepted" if part["ids"] else "dispatching", unknown_residual=bool(part["ids"])
            )
        durable(self.journal(intent), intent)

    def _recover_tag(self, intent, part):
        # A new same-contract order without our tag is a conflict, not ownership evidence.
        # The current trading day's orders cannot establish absence in a prior session.
        poll_started = self.limiter.clock()
        buy = intent["side"] == "BUY"
        try:
            book = self.orders()
            if not isinstance(book, list):
                raise PendingExecution("Incomplete order book during tag recovery")
            matching = [o for o in book if o.get("tag") == part["tag"]]
            history = self._buy_history(part["tag"]) if buy else []
            if any(o.get("tag") != part["tag"] for o in history):
                raise ReconciliationError("Order history returned a different buy tag")
            matching.extend(history)
            rows = self.position_rows()
            if not isinstance(rows, list):
                raise PendingExecution("Incomplete position book during tag recovery")
            if any(
                o["instrument_token"] != intent["key"]
                or o["product"] != "I"
                or o["transaction_type"] != intent["side"]
                for o in matching
            ):
                raise ReconciliationError("Client tag conflicts with submitted instrument, side or product")
            if intent.get("native"):
                return history
            found = [o["order_id"] for o in matching]
            if any(not isinstance(oid, str) or not oid for oid in found):
                raise PendingExecution("Missing order identifier during tag recovery")
            if set(found).difference(part["ids"]):
                self._reset_empty_poll(intent, part)
                part["ids"] = list(dict.fromkeys(part["ids"] + found))
                if buy:
                    part["recovered_by_tag"] = True
                durable(self.journal(intent), intent)
                return history
            # An accepted sibling can coexist with an unindexed residual in a 207 response.
            # Check absence only when the book also accounts for all previously identified IDs.
            known_terminal = {o["order_id"] for o in matching if o["status"].lower() in TERMINAL}
            if not set(part["ids"]).issubset(known_terminal):
                self._reset_empty_poll(intent, part)
                return history
            known = set(intent.get("prior_order_ids", []))
            known.update(oid for child in intent["parts"] for oid in child["ids"])
            conflict = any(
                o["order_id"] not in known
                and o["instrument_token"] == intent["key"]
                and o["transaction_type"] == intent["side"]
                and o["product"] == "I"
                and (
                    o["status"].lower() not in ("cancelled", "canceled", "rejected")
                    or int(o["filled_quantity"])
                )
                for o in book
            )
            positions = [r for r in rows if r["instrument_token"] == intent["key"] and int(r["quantity"])]
            # Confirm the absence of an extra fill even when a sibling was already booked.
            filled = sum(child.get("filled", 0) for child in intent["parts"])
            expected = intent["before"] + (filled if buy else -filled) - self.offset_quantity(intent)
            clear = (
                not conflict
                and all(r["product"] == "I" for r in positions)
                and (sum(int(r["quantity"]) for r in positions) == expected)
            )
        except Blocked:
            self._reset_empty_poll(intent, part)
            raise
        except (AttributeError, KeyError, TypeError, ValueError) as exc:
            self._reset_empty_poll(intent, part)
            raise PendingExecution("Incomplete broker evidence during tag recovery") from exc
        now = self.limiter.clock()
        after = max(part.get("retry_not_before", 0), self.limiter.until)
        same_session = stamp(intent["context"]["time"]).date() == datetime.now(IST).date()
        # sent_at is journaled before dispatch. Recovery keeps the original deadline on restart.
        deadline = finite(part["sent_at"]) + self.config["pending_ttl_seconds"] if buy else after
        if part.get("nonacceptance_polls") and poll_started < deadline:
            self._reset_empty_poll(intent, part)  # Discard an early inference in a pre-upgrade journal.
        if not clear or poll_started < after or now < poll_started or not same_session:
            self._reset_empty_poll(intent, part)
            return history
        first = part.get("empty_poll_at")
        if first is None or first < after or poll_started < first:
            self._reset_empty_poll(intent, part)
            part["empty_poll_at"] = now
        elif (
            poll_started - first >= INDEX_SETTLE_SECONDS
            and not part.get("nonacceptance_polls")
            and poll_started >= deadline
        ):
            part.update(nonacceptance_polls=[first, poll_started], confirmed_net=expected)
            if part["ids"]:
                part["residual_absent"] = True
            else:
                part["status"] = "rejected"
                reason = "buy intent expired without broker evidence" if buy else "confirmed non-acceptance"
                part["rejected"].append({"reason": reason, "confirmed_by_polls": True})
        else:
            return history
        durable(self.journal(intent), intent)
        return history

    def _child_details(self, oid, history):
        try:
            return self._get("/v2/order/details", {"order_id": oid})
        except BrokerHTTPError as exc:
            if exc.response.status not in (400, 404) or exc.response.codes != {"UDAPI100010"}:
                raise
            # History may index a terminal fill before the details endpoint. Match one order ID,
            # never sum its lifecycle events. Conflicting terminal records require another poll.
            terminal = [
                row for row in history if row["order_id"] == oid and row["status"].lower() in TERMINAL
            ]
            if not terminal:
                raise
            last = terminal[-1]
            for row in terminal[:-1]:
                if (row["filled_quantity"], row["average_price"]) != (
                    last["filled_quantity"],
                    last["average_price"],
                ):
                    raise PendingExecution("Conflicting terminal fills in tagged buy history") from exc
            return last

    def _verify_part(self, intent, part):
        if part.pop("throttle_rejection", False) and not part["ids"]:
            # Older outstanding journals could mark a 429 rejected after just one book read.
            if intent.get("complete"):
                intent["booking_before_recovery"] = dict(id=intent["id"], quantity=intent["filled"],
                                                         value=intent["value"], fees=intent["fees"])
            part.update(status="dispatching", rejected=[])
            durable(self.journal(intent), intent)
        inferred = part.get("nonacceptance_polls")
        if part["status"] in ("verified", "rejected") and not inferred:
            return
        part.setdefault("rejected", [])
        history = []
        if (
            not part["ids"] or part.get("unknown_residual") or inferred or part.get("recovered_by_tag")
            or (intent["side"] == "BUY" and "retry_not_before" in part)
        ):
            history = self._recover_tag(intent, part)
            if not part["ids"]:
                return
        self.remember(intent)
        ids = [oid for child in intent["parts"] for oid in child["ids"]]
        if len(set(ids)) != len(ids):
            raise ReconciliationError("Order identifiers overlap across slices")
        details = [self._child_details(oid, history) for oid in part["ids"]]
        filled = 0
        value = fees = 0.0
        open_ids, times, breakdown = [], [], {}
        for oid, row in zip(part["ids"], details):
            if (
                row["order_id"] != oid
                or row["instrument_token"] != intent["key"]
                or row["product"] != "I"
                or row["transaction_type"] != intent["side"]
                or (not intent.get("native") and row.get("tag") != part["tag"])
            ):
                raise ReconciliationError("Broker child identity differs from its submitted intent")
            count, avg = int(row["filled_quantity"]), finite(row["average_price"] or 0)
            if not 0 <= count <= int(row["quantity"]) or (count and avg <= 0):
                raise ReconciliationError("Invalid verified fill")
            if count and not (intent.get("native") or part.get("market")):
                if (intent["side"] == "BUY" and avg > part["price"] + 1e-8) or (
                    intent["side"] == "SELL" and avg < part["price"] - 1e-8
                ):
                    raise ReconciliationError("Verified fill violates limit price")
            status = row["status"].lower()
            if status not in TERMINAL:
                open_ids.append(oid)
            if status == "rejected" and not any(x.get("order_id") == oid for x in part["rejected"]):
                part["rejected"].append(
                    {"order_id": oid, "quantity": int(row["quantity"]), "reason": row.get("status_message")}
                )
            if count:
                ts = row.get("exchange_timestamp") or row.get("order_timestamp")
                if ts:
                    dt = datetime.fromisoformat(ts)
                    times.append((dt if dt.tzinfo else dt.replace(tzinfo=IST)).astimezone(IST).isoformat())
                reported = row.get("charges")
                actual = reported.get("total") if isinstance(reported, dict) else reported
                charge = (
                    finite(actual)
                    if actual is not None
                    else part.get("fee_reserve", self.config["fee_per_side"])
                )
                if charge < 0:
                    raise ReconciliationError("Invalid fill charges")
                breakdown[oid] = dict(
                    filled=count, value=avg * count, fees=charge, provisional=actual is None
                )
                fees += charge
            filled += count
            value += count * avg
        accepted = sum(int(r["quantity"]) for r in details)
        rejected_qty = sum(
            int((x.get("payload") or {}).get("quantity") or x.get("quantity") or 0)
            for x in part["rejected"]
            if not x.get("order_id")
        )
        # A partial-success summary can confirm every submitted line even when error quantities are absent.
        summary = part.get("summary", {})
        exhaustive = (
            summary.get("success") == len(details)
            and summary.get("error") == len(part["rejected"])
            and summary.get("total") == len(details) + len(part["rejected"])
            and bool(part["rejected"])
        )
        residual = part["size"] - accepted - rejected_qty
        if residual > 0 and part.get("residual_absent"):
            part["rejected"].append({"quantity": residual, "reason": "confirmed residual non-acceptance", "confirmed_by_polls": True})
            rejected_qty += residual
        unknown = accepted + rejected_qty < part["size"] and (not exhaustive or "retry_not_before" in part)
        if (
            accepted > part["size"]
            or accepted + rejected_qty > part["size"]
            or filled < part.get("filled", 0)
        ):
            raise ReconciliationError("Broker child quantities conflict with the durable intent")
        part.update(
            status="accepted" if open_ids or unknown else "verified",
            unknown_residual=unknown,
            filled=filled,
            value=value,
            fees=fees,
            filled_orders=len(breakdown),
            fills=breakdown,
            fill_time=max(times, default=None),
        )
        durable(self.journal(intent), intent)
        mandatory_limit = intent["side"] == "SELL" and intent["context"].get("reason") in MANDATORY_EXITS and not part.get("market")
        if open_ids and (mandatory_limit or self.limiter.clock() - part.get("sent_at", 0) >= self.settings["status_timeout_seconds"]):
            for oid in open_ids:
                try:
                    self.cancel(oid)
                except (RateLimited, PendingExecution) as exc:
                    part["cancel_pending"] = str(exc)
                    durable(self.journal(intent), intent)

    def cancel(self, oid):
        # Caller reads current working status before each cancellation attempt.
        self._request("DELETE", "/v3/order/cancel", {"order_id": oid})

    def cancel_owned(self):
        for path in (self.path, self.exit_path):
            if path.exists():
                self.remember(json.loads(path.read_text()))
        waiting = set(json.loads(self.cancel_path.read_text())) if self.cancel_path.exists() else set()
        working = [r for r in self.orders() if self.owns(r) and r["status"].lower() not in TERMINAL]
        waiting.update(r["order_id"] for r in working)
        if waiting:
            durable(self.cancel_path, sorted(waiting))
        for row in working:
            try:
                self.cancel(row["order_id"])
            except (RateLimited, PendingExecution) as exc:
                self.alert(f"Cancellation pending for {row['order_id']}: {exc}")
        for oid in list(waiting):
            row = self._get("/v2/order/details", {"order_id": oid})
            if row.get("order_id") == oid and row["status"].lower() in TERMINAL:
                waiting.remove(oid)
        if self.cancel_path.exists():
            durable(self.cancel_path, sorted(waiting))
        return waiting

    def journal(self, intent):
        return self.exit_path if intent.get("offsets_buy") else self.path

    def offset_quantity(self, intent):
        return sum(qty for parent, qty in self.offset_sales.values() if parent == intent["id"])

    def resolve(self, path=None):
        intent = json.loads((path or self.path).read_text())
        for part in intent["parts"]:
            self._verify_part(intent, part)
        quantity = sum(p.get("filled", 0) for p in intent["parts"])
        value = sum(p.get("value", 0.0) for p in intent["parts"])
        expected = intent["before"] + (quantity if intent["side"] == "BUY" else -quantity)
        expected -= self.offset_quantity(intent)
        if intent.get("offsets_buy"):
            parent = json.loads(self.path.read_text())
            if parent["id"] != intent["offsets_buy"]:
                raise ReconciliationError("Priority liquidation has a different parent buy")
            for part in parent["parts"]:
                self._verify_part(parent, part)
            expected += sum(p.get("filled", 0) for p in parent["parts"]) - intent["parent_filled_at_submit"]
        try:
            if self.positions().get(intent["key"], 0) != expected:
                raise PendingExecution("Awaiting verified post-order position")
        except Blocked:
            for part in intent["parts"]:
                self._reset_empty_poll(intent, part)
            raise
        complete = all(p["status"] in ("verified", "rejected") for p in intent["parts"])
        intent.update(
            fill_time=max((p["fill_time"] for p in intent["parts"] if p.get("fill_time")), default=None),
            filled=quantity,
            average=value / quantity if quantity else 0.0,
            value=value,
            fees=sum(
                p.get("fees", self.config["fee_per_side"] * p.get("filled_orders", 0))
                for p in intent["parts"]
            ),
            complete=complete,
        )
        durable(self.journal(intent), intent)
        if not complete and not quantity:
            raise PendingExecution("Awaiting terminal order evidence or tag recovery after cancel/dispatch")
        return intent

    def acknowledge(self, intent):
        if not intent.get("complete", True):
            raise PendingExecution("Intent still has unresolved children")
        self.remember(intent)
        emit(self.folder / "live_execution.jsonl", {k: v for k, v in intent.items() if k != "wallet_before"})
        self.journal(intent).unlink()
        sync_directory(self.folder)
