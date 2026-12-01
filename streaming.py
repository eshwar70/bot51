"""SDK V3 feed decoding and subscriptions, with verified TLS and per-key REST fallback."""

from collections import deque
from datetime import timedelta
import json
import ssl
import threading
from urllib.parse import urlparse

from core import INDEX, Blocked, finite, stamp

VIX = "NSE_INDEX|India VIX"


class UpstoxStreams:
    def __init__(self, settings, tick_window_seconds=20):
        self.settings = settings
        self.lock = threading.RLock()
        self.stop = threading.Event()
        self.quotes = {}
        self.held_key = None
        self.held_marks = deque()
        self.tick_history = timedelta(seconds=2 * tick_window_seconds)
        self.ticks = deque()
        self.desired = {INDEX, VIX}
        self.market = None
        self.online = False
        self.portfolio_healthy = False
        self.epoch = 0
        self.portfolio_event = threading.Event()
        self.sockets = {}
        self.threads = []

    def start(self, token, live=False, market_enabled=True):
        import upstox_client as sdk
        import websocket
        from upstox_client.feeder.market_data_feeder_v3 import MarketDataFeederV3
        from upstox_client.feeder.portfolio_data_feeder import PortfolioDataFeeder

        config = sdk.Configuration()
        config.access_token = token
        client = sdk.ApiClient(config)
        for portfolio in ([False] if market_enabled else []) + ([True] if live else []):
            if portfolio:
                stream = sdk.PortfolioDataStreamer(client, order_update=True, position_update=True)
                feeder = PortfolioDataFeeder(client, order_update=True, position_update=True)
                stream.on("message", self.portfolio_update)
                stream.on("open", self.portfolio_open)
            else:
                stream = sdk.MarketDataStreamerV3(client, [], "full")
                feeder = MarketDataFeederV3(client)
                stream.on("message", self.receive)
                stream.on("open", self.market_open)
                self.market = stream
            # Keep the SDK protobuf/portfolio decoders and subscription protocol. Its 2.31
            # default feeder disables certificate verification, so own the socket/TLS lifecycle.
            stream.feeder = feeder
            thread = threading.Thread(
                target=self._connect,
                args=(sdk.WebsocketApi(client), websocket, stream, portfolio),
                daemon=True,
            )
            self.threads.append(thread)
            thread.start()

    def _connect(self, api, websocket, stream, portfolio):
        attempts = 0
        while not self.stop.is_set() and attempts < self.settings["reconnect_attempts"]:
            opened = threading.Event()

            def on_open(ws):
                with self.lock:
                    if self.stop.is_set():
                        ws.close()
                        return
                    if not portfolio:
                        stream.subscriptions["full"] = set(self.desired)
                    stream.handle_open(ws)
                    opened.set()

            try:
                kw = {"_request_timeout": self.settings["auth_timeout_seconds"]}
                response = (
                    api.get_portfolio_stream_feed_authorize("2.0", position_update=True, **kw)
                    if portfolio
                    else api.get_market_data_feed_authorize_v3(**kw)
                )
                url = response.data.authorized_redirect_uri
                host = urlparse(url)
                if host.scheme != "wss" or not (host.hostname or "").endswith(".upstox.com"):
                    raise Blocked("Invalid authorized stream URL")
                def on_error(ws, error):
                    if portfolio:
                        self.portfolio_down()
                ws = websocket.WebSocketApp(url, on_open=on_open, on_message=stream.handle_message, on_error=on_error)
                with self.lock:
                    if self.stop.is_set():
                        return
                    self.sockets[portfolio] = stream.feeder.ws = ws
                ws.run_forever(
                    sslopt={
                        "context": ssl.create_default_context(),
                        "cert_reqs": ssl.CERT_REQUIRED,
                        "check_hostname": True,
                    },
                    ping_interval=self.settings["ping_interval_seconds"],
                    ping_timeout=self.settings["ping_timeout_seconds"],
                )
            except Exception:
                # The REST path continues. SDK errors may contain the signed feed URL.
                pass
            finally:
                with self.lock:
                    self.sockets.pop(portfolio, None)
                    if portfolio:
                        self.portfolio_healthy = False
                    else:
                        self.online = False
                        self.quotes.clear()
                        self.ticks.clear()
                    self.epoch += 1
                    self.portfolio_event.set()
            attempts = 0 if opened.is_set() else attempts + 1
            self.stop.wait(self.settings["reconnect_seconds"])

    def reconnected(self):
        with self.lock:
            self.epoch += 1
            self.portfolio_event.set()

    def portfolio_open(self):
        with self.lock:
            self.portfolio_healthy = True
            self.reconnected()

    def portfolio_down(self):
        with self.lock:
            self.portfolio_healthy = False
            self.reconnected()

    def needs_reconciliation(self):
        with self.lock:
            dirty = self.portfolio_event.is_set()
            self.portfolio_event.clear()
            return dirty or not self.portfolio_healthy

    def market_open(self):
        with self.lock:
            self.quotes.clear()
            self.ticks.clear()
            self.online = True
            self.reconnected()

    def portfolio_update(self, message):
        try:
            row = json.loads(message) if isinstance(message, (str, bytes)) else message
            if row.get("update_type") in ("order", "position") or row.get("order_id"):
                self.portfolio_event.set()
            else:
                self.portfolio_down()
        except (TypeError, ValueError, AttributeError):
            self.portfolio_down()

    def subscribe(self, keys):
        with self.lock:
            self.desired = set(keys) | {INDEX, VIX}
            if not self.online or not self.market:
                return
            active = set(self.market.subscriptions["full"])
            try:
                if active - self.desired:
                    self.market.unsubscribe(sorted(active - self.desired))
                if self.desired - active:
                    self.market.subscribe(sorted(self.desired - active), "full")
            except Exception:
                # Failed changes will be retried on the next snapshot or reconnect.
                self.quotes.clear()

    def watch_position(self, key):
        with self.lock:
            if key != self.held_key:
                self.held_marks.clear()
                self.held_key = key

    def take_marks(self, key):
        with self.lock:
            if self.held_key != key:
                return []
            marks = list(self.held_marks)
            self.held_marks.clear()
            return marks

    def receive(self, message):
        if not message.get("currentTs"):
            return
        with self.lock:
            for key, data in message.get("feeds", {}).items():
                if key not in self.desired:
                    continue
                try:
                    full = data.get("fullFeed", {})
                    row = full.get("marketFF") or full.get("indexFF") or data
                    ltpc = row["ltpc"]
                    ts = (
                        stamp(ltpc.get("ltt") or message["currentTs"])
                        if key in (INDEX, VIX)
                        else stamp(message["currentTs"])
                    )
                    price = finite(ltpc["ltp"])
                    if price <= 0 or (key in self.quotes and ts < stamp(self.quotes[key]["timestamp"])):
                        continue
                    day = next(
                        (x for x in row.get("marketOHLC", {}).get("ohlc", []) if x.get("interval") == "1d"),
                        {},
                    )
                    quote = dict(
                        instrument_token=key,
                        timestamp=ts.isoformat(),
                        last_price=price,
                        ohlc={**day, "close": ltpc.get("cp")},
                    )
                    if key.startswith("NSE_FO|"):
                        level = row["marketLevel"]["bidAskQuote"][0]
                        bid, ask = finite(level["bidP"]), finite(level["askP"])
                        bq, aq = int(level["bidQ"]), int(level["askQ"])
                        if not 0 < bid <= ask or min(bq, aq) <= 0:
                            self.quotes.pop(key, None)
                            continue
                        if key == self.held_key:
                            # Preserve intracycle peaks and retracements, coalescing identical depth updates.
                            if not self.held_marks or self.held_marks[-1][1:] != (bid, bq):
                                self.held_marks.append((ts, bid, bq))
                        quote["depth"] = {
                            "buy": [dict(price=bid, quantity=bq)],
                            "sell": [dict(price=ask, quantity=aq)],
                        }
                    elif key.startswith("NSE_EQ|") and not day.get("open"):
                        continue
                    self.quotes[key] = quote
                    if key == INDEX and (not self.ticks or self.ticks[-1]["timestamp"] != quote["timestamp"]):
                        self.ticks.append(dict(timestamp=quote["timestamp"], ltp=price))
                        cutoff = ts - self.tick_history
                        while self.ticks and stamp(self.ticks[0]["timestamp"]) < cutoff:
                            self.ticks.popleft()
                except (KeyError, IndexError, TypeError, ValueError, Blocked):
                    self.quotes.pop(key, None)

    def read(self, keys, now):
        with self.lock:
            if not self.online:
                return {}, []
            fresh = {
                k: q
                for k in keys
                if (q := self.quotes.get(k))
                and 0 <= (now - stamp(q["timestamp"])).total_seconds() <= self.settings["max_age_seconds"]
            }
            return fresh, list(self.ticks) if INDEX in fresh else []

    def close(self):
        self.stop.set()
        self.portfolio_down()
        with self.lock:
            sockets = list(self.sockets.values())
        for ws in sockets:
            ws.close()
        for thread in self.threads:
            thread.join(timeout=1)
