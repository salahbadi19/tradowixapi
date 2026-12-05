#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
╔══════════════════════════════════════════════════════════════════════╗
║  TradoWix Terminal — professional terminal trading client            ║
║  TradoWix unofficial terminal client (reverse-engineered)            ║
╠══════════════════════════════════════════════════════════════════════╣
║  Protocol matches the platform's real behavior (mined from its code):║
║   • REST  : POST /api/auth/login {email,password,twoFactorCode}     ║
║             ← {success, sessionToken, user, ...} + session cookie    ║
║   • WS    : wss://api.tradowix.com/ws                               ║
║             ← authRequired → {"type":"authenticate","token":...}     ║
║             → authenticated → subscribe(topics) → price stream       ║
║   • WS requests carry requestId as req-<epoch>-<random> (like browser)║
╚══════════════════════════════════════════════════════════════════════╝

Run:
    pip install requests websocket-client
    python app.py

Important note: the "self-discovery" layer (ProtocolProbe) tries candidate
message formats for the undocumented operations (candles/assets/trades) in
order, adopts the format the server accepts, and logs every message to
tradowix_traffic.jsonl so any format can be tuned immediately after the
first real session.
"""
from __future__ import annotations

import getpass
import json
import os
import random
import re
import signal
import sys
import threading
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Callable, Optional

try:
    import requests
except ImportError:
    print("The 'requests' library is not installed — run:  pip install requests")
    sys.exit(1)

try:
    import websocket  # websocket-client
except ImportError:
    print("The 'websocket-client' library is not installed — run:  pip install websocket-client")
    sys.exit(1)

APP_NAME = "TradoWix Terminal"
APP_VERSION = "1.2.0"

# ════════════════════════ Platform constants (mined from official code) ════════════════════════
BASE_URL = "https://tradowix.com"
API_BASE = "https://tradowix.com"          # REST runs on the main domain with the session cookie
WS_URL = "wss://api.tradowix.com/ws"        # live-data server (authentication required)
ADMIN_WS_URL = "wss://api.tradowix.com/ws/admin"  # admin channel (not used)

EP_LOGIN = "/api/auth/login"
EP_ME = "/api/auth/me"
EP_BALANCE = "/api/user/balance"
EP_DEMO_SET = "/api/user/demo/set"
EP_DEMO_RESET = "/api/user/demo/reset"

# Supported timeframes (minutes per candle)
TIMEFRAMES: dict[str, int] = {
    "S5": 5 / 60, "S15": 15 / 60, "S30": 30 / 60,
    "M1": 1, "M2": 2, "M5": 5, "M15": 15, "M30": 30,
    "H1": 60, "H4": 240, "D1": 1440,
}

# Common binary-options trade expiry durations (seconds)
DURATIONS: list[int] = [30, 60, 120, 300, 600, 900, 1800, 3600, 14400, 86400]

TRAFFIC_LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tradowix_traffic.jsonl")
PROFILE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".tradowix_profile.json")
CREDENTIALS_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".tradowix_credentials.json")

# Common assets (from the decompiled code — default display when live fetch fails)
FALLBACK_ASSETS = [
    "EURUSD-OTC", "GBPUSD-OTC", "AUDUSD-OTC", "NZDUSD-OTC", "USDCAD-OTC", "USDCHF-OTC",
    "EURGBP-OTC", "EURAUD-OTC", "GBPAUD-OTC", "AUDNZD-OTC", "AUDCAD-OTC", "NZDCAD-OTC",
    "USDSGD-OTC", "USDMXN-OTC", "USDTRY-OTC", "USDZAR-OTC",
    "EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "USDCAD", "USDCHF", "NZDUSD",
    "BTCUSD", "ETHUSD", "BNBUSD", "SOLUSD", "LTCUSD", "XRPUSD", "ADAUSD", "DOGEUSD",
]


# ════════════════════════ Terminal colors ════════════════════════
class C:
    RESET = "\033[0m"
    BOLD = "\033[1m"
    DIM = "\033[2m"
    RED = "\033[91m"
    GREEN = "\033[92m"
    YELLOW = "\033[93m"
    BLUE = "\033[94m"
    MAGENTA = "\033[95m"
    CYAN = "\033[96m"
    WHITE = "\033[97m"
    BG_BLUE = "\033[44m"
    BG_DARK = "\033[48;5;236m"

    @classmethod
    def strip(cls, s: str) -> str:
        return re.sub(r"\033\[[0-9;]*m", "", s)

    @classmethod
    def disable_if(cls, enabled: bool):
        if not enabled:
            for name in ("RESET", "BOLD", "DIM", "RED", "GREEN", "YELLOW", "BLUE",
                         "MAGENTA", "CYAN", "WHITE", "BG_BLUE", "BG_DARK"):
                setattr(cls, name, "")


NO_COLOR = bool(os.environ.get("NO_COLOR")) or not sys.stdout.isatty()
C.disable_if(not NO_COLOR)


def cprint(msg: str = "", color: str = "", **kw):
    print(f"{color}{msg}{C.RESET}", **kw)


def now_str() -> str:
    return datetime.now().strftime("%H:%M:%S")


def ts_to_str(ts: float) -> str:
    """Convert a timestamp (seconds or milliseconds) to a readable string."""
    if ts is None:
        return "?"
    if ts > 1e12:          # milliseconds
        ts = ts / 1000.0
    try:
        return datetime.fromtimestamp(ts).strftime("%Y-%m-%d %H:%M:%S")
    except Exception:
        return str(ts)


def input_default(prompt: str, default: str = "") -> str:
    tip = f" {C.DIM}[{default}]{C.RESET}" if default else ""
    val = input(f"{prompt}{tip}: ").strip()
    return val or default


def choose_from_list(title: str, options: list[str], start: int = 1) -> Optional[str]:
    """Show a selection list (free typing preferred, numbers optional)."""
    print(f"\n{C.CYAN}{title}{C.RESET}")
    print(f"{C.DIM}Type the number or the name directly (e.g. EURUSD-OTC or M5) — empty to cancel{C.RESET}")
    raw = input("> ").strip()
    if not raw:
        return None
    if raw.isdigit():
        idx = int(raw) - start
        if 0 <= idx < len(options):
            return options[idx]
        print(f"{C.RED}Number out of range{C.RESET}")
        return None
    # free matching (case-insensitive)
    rl = raw.lower()
    for o in options:
        if o.lower() == rl:
            return o
    for o in options:  # partial match
        if rl in o.lower():
            return o
    return raw  # pass the value through — the server is the judge


def confirm(prompt: str, default_yes: bool = False) -> bool:
    tip = "Y/n" if default_yes else "y/N"
    val = input(f"{prompt} {C.DIM}[{tip}]{C.RESET}: ").strip().lower()
    if not val:
        return default_yes
    return val in ("y", "yes")


# ════════════════════════ Saved login credentials ════════════════════════
def load_credentials() -> Optional[dict]:
    """Load the saved login credentials {email, password} (if present)."""
    try:
        with open(CREDENTIALS_PATH, encoding="utf-8") as f:
            data = json.load(f)
        if isinstance(data, dict) and data.get("email") and data.get("password"):
            return {"email": str(data["email"]), "password": str(data["password"])}
    except (OSError, ValueError):
        pass
    return None


def save_credentials(email: str, password: str) -> bool:
    """Save the login credentials locally for next time (owner-only permissions)."""
    try:
        with open(CREDENTIALS_PATH, "w", encoding="utf-8") as f:
            json.dump({"email": email, "password": password}, f, ensure_ascii=False, indent=1)
        try:
            os.chmod(CREDENTIALS_PATH, 0o600)   # owner-only on POSIX
        except OSError:
            pass
        return True
    except OSError:
        return False


# ════════════════════════ Full traffic recorder ════════════════════════
class TrafficRecorder:
    """Logs every WS message (like browser devtools) into JSONL."""

    def __init__(self, path: str = TRAFFIC_LOG, enabled: bool = True):
        self.path = path
        self.enabled = enabled
        self._lock = threading.Lock()

    def log(self, direction: str, payload: Any, note: str = ""):
        if not self.enabled:
            return
        rec = {"t": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
               "dir": direction, "data": payload}
        if note:
            rec["note"] = note
        try:
            with self._lock, open(self.path, "a", encoding="utf-8") as f:
                f.write(json.dumps(rec, ensure_ascii=False) + "\n")
        except OSError:
            pass


# ════════════════════════ REST client (auth + balance) ════════════════════════
class TradoWixAuth:
    """REST login and session acquisition (WS token + cookie for requests).

    Browser packet: apiClient.post("/api/auth/login", {email, password, twoFactorCode})
    Response: {success, sessionToken, user, requiresEmailVerification, requiresTwoFactor, oauthOnly}
    All later REST requests use the session cookie (credentials: include).
    """

    def __init__(self, recorder: TrafficRecorder):
        self.http = requests.Session()
        self.http.headers.update({
            "User-Agent": ("Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                           "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"),
            "Origin": BASE_URL,
            "Referer": BASE_URL + "/",
            "Accept": "application/json",
        })
        self.recorder = recorder
        self.session_token: Optional[str] = None
        self.user: dict[str, Any] = {}
        self.email: Optional[str] = None
        self.password: Optional[str] = None

    # ── login ──
    def login(self, email: str, password: str, two_factor: Optional[str] = None,
              interactive_2fa: Optional[Callable[[], str]] = None) -> bool:
        """Log in. Returns True on success. Supports entering a 2FA code on demand."""
        self.email, self.password = email, password
        for attempt in range(2):  # two tries: the first may ask for 2FA
            body = {"email": email, "password": password}
            if two_factor:
                body["twoFactorCode"] = two_factor
            ok, data = self._post_json(EP_LOGIN, body)
            self.recorder.log("http", {"endpoint": EP_LOGIN, "response": data})
            if not ok:
                return False
            if not data.get("success"):
                # known cases from the platform's actual response
                if data.get("requiresTwoFactor"):
                    if interactive_2fa is None or attempt == 1:
                        print(f"{C.RED}Account is protected by 2FA and the code could not be provided.{C.RESET}")
                        return False
                    two_factor = interactive_2fa()
                    if not two_factor:
                        return False
                    continue
                if data.get("requiresEmailVerification"):
                    print(f"{C.RED}Email not verified. Open the browser, activate the account from the "
                          f"verification email, then try again.{C.RESET}")
                    if confirm("Send a new verification email now?"):
                        self._post_json("/api/auth/resend-verification", {"email": email})
                    return False
                if data.get("oauthOnly"):
                    print(f"{C.RED}This account uses Google sign-in only — password login is not possible.{C.RESET}")
                    return False
                print(f"{C.RED}Login failed: {data.get('message', 'unknown reason')}{C.RESET}")
                return False
            # success
            self.session_token = data.get("sessionToken")
            self.user = data.get("user") or {}
            print(f"{C.GREEN}✓ Logged in: {self.user.get('displayName') or email}{C.RESET}")
            if self.user:
                created = self.user.get("createdAt")
                if created:
                    print(f"{C.DIM}  Account created: {created}{C.RESET}")
            return bool(self.session_token)
        return False

    # ── requests ──
    def _post_json(self, path: str, body: Any) -> tuple[bool, dict]:
        try:
            r = self.http.post(API_BASE + path, json=body, timeout=20)
            try:
                data = r.json()
            except ValueError:
                data = {"success": False, "message": f"non-JSON response ({r.status_code})"}
            if r.status_code >= 500:
                return False, {"success": False, "message": f"server error {r.status_code}"}
            return True, data
        except requests.RequestException as e:
            return False, {"success": False, "message": f"network error: {e}"}

    def _get_json(self, path: str) -> tuple[bool, dict]:
        try:
            r = self.http.get(API_BASE + path, timeout=20)
            try:
                data = r.json()
            except ValueError:
                data = {"success": False, "message": f"non-JSON response ({r.status_code})"}
            return (r.status_code < 400), data
        except requests.RequestException as e:
            return False, {"success": False, "message": f"network error: {e}"}

    # ── known endpoints ──
    def me(self) -> dict:
        ok, data = self._get_json(EP_ME)
        return data if ok else {}

    def balance(self) -> dict:
        ok, data = self._get_json(EP_BALANCE)
        return data if ok else {}

    def demo_set(self, amount: float) -> dict:
        ok, data = self._post_json(EP_DEMO_SET, {"amount": amount})
        return data if ok else {}

    def demo_reset(self) -> dict:
        ok, data = self._post_json(EP_DEMO_RESET, {})
        return data if ok else {}


# ════════════════════════ WebSocket client ════════════════════════
@dataclass
class PendingRequest:
    future: threading.Event = field(default_factory=threading.Event)
    response: Optional[dict] = None
    error: Optional[str] = None


class TradoWixWS:
    """wss://api.tradowix.com/ws client — mirrors the decompiled onmessage pipeline:

    1) connect → server sends {"type":"authRequired",...}
    2) we send {"type":"authenticate","token":<sessionToken>} (the exact same message)
    3) server → {"type":"authenticated",...}  ← the success message (not "ready"!)
       then we re-send subscriptions and flush the message queue
       (resubscribeHandlers + flushMessageQueue)
    4) error before authentication → retry authenticate up to 3 times every 2s then reconnect
       (same authErrorRetryCount as the browser)
    5) "Invalid or expired session" → session expired: disconnect without reconnect + expireSession
       (exactly the browser behavior)
    6) periodic ping (pong without requestId = heartbeat) + timeSync for server clock offset
    7) reconnect with exponential backoff and jitter (scheduleReconnect)
    Note: the browser also sends {"type":"sessionSync","state":<sealed context>} every 60s
    after success — the context is sealed with a device fingerprint (module 591610) that
    cannot be forged from Python; it is sent after "authenticated" so it does not block
    authentication. We skip it to avoid sending a fabricated state.
    """

    def __init__(self, token: str, recorder: TrafficRecorder,
                 on_ready: Optional[Callable[[], None]] = None,
                 on_status: Optional[Callable[[str], None]] = None,
                 on_session_expired: Optional[Callable[[], None]] = None,
                 user_agent: str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                                   "AppleWebKit/537.36 (KHTML, like Gecko) "
                                   "Chrome/131.0.0.0 Safari/537.36",
                 cookie_header: str = ""):
        self.token = token
        self.recorder = recorder
        self.on_ready_cb = on_ready
        self.on_status_cb = on_status
        self.on_session_expired_cb = on_session_expired
        self.user_agent = user_agent   # same UA for REST and WS — the session is tied to it
        self.cookie_header = cookie_header  # session cookies sent in the WS handshake like the browser
        self.ws: Optional[websocket.WebSocketApp] = None
        self.connected = threading.Event()
        self.authenticated = threading.Event()
        self.closed_by_user = False
        self.session_expired = False

        self._subscribed_topics: list[str] = []       # same as subscribedTopics in the browser
        self._handlers: dict[str, list[Callable[[dict], None]]] = {}
        self._pending: dict[str, PendingRequest] = {}
        self._pending_lock = threading.Lock()
        self._req_counter = 0
        self._send_lock = threading.Lock()
        self._ping_thread: Optional[threading.Thread] = None
        self._recv_thread: Optional[threading.Thread] = None
        self._auth_error_retries = 0                  # like authErrorRetryCount (max 3)
        self._message_queue: list[dict] = []           # like messageQueue (max 200)

        # useful metrics
        self.server_offset_ms = 0.0    # server clock offset vs ours
        self.last_pong = 0.0
        self.messages_in = 0

    # ── run ──
    def run_forever(self, threaded: bool = True):
        self.closed_by_user = False
        if threaded:
            self._recv_thread = threading.Thread(target=self._run_loop, daemon=True,
                                                name="tradowix-ws")
            self._recv_thread.start()
        else:
            self._run_loop()

    def _run_loop(self):
        backoff = 1.0
        while not self.closed_by_user:
            if self.session_expired:
                # same as the browser: no auto-reconnect after session expiry
                self._status("session expired — please log in again (option L in the menu)")
                break
            try:
                self._status("connecting")
                self._auth_error_retries = 0
                hs = {"Origin": BASE_URL, "User-Agent": self.user_agent}
                if self.cookie_header:
                    hs["Cookie"] = self.cookie_header
                self.ws = websocket.WebSocketApp(
                    WS_URL,
                    on_open=self._on_open,
                    on_message=self._on_message,
                    on_error=self._on_error,
                    on_close=self._on_close,
                    header=hs,
                )
                self.ws.run_forever(ping_interval=25, ping_timeout=10)
                if self.closed_by_user or self.session_expired:
                    break
                self._status(f"disconnected — reconnecting in {backoff:.0f}s")
            except Exception as e:  # noqa: BLE001
                self._status(f"connection error: {e}")
            time.sleep(backoff)
            backoff = min(backoff * 1.7, 30.0)

    def close(self):
        self.closed_by_user = True
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass

    # ── events ──
    def _status(self, s: str):
        if self.on_status_cb:
            try:
                self.on_status_cb(s)
            except Exception:
                pass

    def _on_open(self, _ws):
        self.connected.set()
        self._status("connected — awaiting authentication")
        # the browser starts a heartbeat — we start our own ping thread
        if not self._ping_thread or not self._ping_thread.is_alive():
            self._ping_thread = threading.Thread(target=self._ping_loop, daemon=True)
            self._ping_thread.start()

    def _on_error(self, _ws, err):
        self._status(f"error: {err}")

    def _on_close(self, _ws, code, reason):
        self.connected.clear()
        self.authenticated.clear()
        self._fail_all_pending(f"connection closed (code={code})")
        self._status(f"connection lost {code} {reason or ''}")

    # ── receive & dispatch ──
    def _on_message(self, _ws, raw: str):
        self.messages_in += 1
        try:
            msg = json.loads(raw)
        except ValueError:
            self.recorder.log("in", {"raw": raw[:400], "parse": "not JSON"})
            return
        self.recorder.log("in", msg)
        mtype = msg.get("type", "")

        # handle the known cases from the decompiled code
        if mtype == "pong":
            self.last_pong = time.time()
            return
        if mtype == "authRequired":
            self._send_immediate({"type": "authenticate", "token": self.token})
            return
        # clock sync: update the offset if a timestamp exists, then keep processing
        ts = msg.get("timestamp")
        if isinstance(ts, (int, float)):
            self.server_offset_ms = ts - time.time() * 1000
        if mtype == "timeSync":
            return
        # ✦ the real auth-success message is "authenticated" (from the decompiled code:
        #   "authenticated"===i.type → _isAuthenticated=true + resubscribe + flush)
        #   we keep "ready" as a fallback synonym.
        if mtype in ("authenticated", "ready"):
            if not self.authenticated.is_set():
                self.authenticated.set()
                self._status("authenticated ✓")
                self._resubscribe()
                self._flush_message_queue()
                if self.on_ready_cb:
                    try:
                        self.on_ready_cb()
                    except Exception:
                        pass
            return
        if mtype == "error":
            data = msg.get("data") or {}
            err_text = str(data.get("error") or data.get("Error")
                           or msg.get("message") or msg.get("error") or "")
            rid = msg.get("requestId")
            if rid:
                with self._pending_lock:
                    pr = self._pending.pop(rid, None)
                if pr:
                    pr.error = err_text or json.dumps(msg, ensure_ascii=False)
                    pr.future.set()
                    return
            # from the decompiled code: invalid/expired session ⇒ expireSession + final disconnect
            low = err_text.lower()
            if ("invalid or expired session" in low or "session not found" in low
                    or "session expired" in low):
                self._expire_session()
                return
            # error before authentication completes ⇒ retry authenticate (up to 3 times
            # every 2s, then reconnect)
            if not self.authenticated.is_set() and not self.session_expired:
                if self._auth_error_retries < 3:
                    self._auth_error_retries += 1
                    self._status(f"auth error ({self._auth_error_retries}/3) — "
                                 f"retrying in 2s: {err_text}")
                    threading.Timer(2.0, self._reauthenticate).start()
                return
            # error not tied to a request — show it once
            self._status(f"server error: {data.get('error', data)}")
            self._emit("error", msg)
            return

        # reply to a requestId request? (tradeFailed = trade rejected = request failure)
        rid = msg.get("requestId")
        if rid:
            with self._pending_lock:
                pr = self._pending.pop(rid, None)
            if pr:
                if mtype == "tradeFailed":
                    data = msg.get("data") or {}
                    pr.error = str(data.get("Error") or data.get("error") or
                                   "trade execution failed")
                else:
                    pr.response = msg
                pr.future.set()
        self._emit(mtype or "unknown", msg)

    def on(self, mtype: str, cb: Callable[[dict], None]):
        self._handlers.setdefault(mtype, []).append(cb)

    def _emit(self, mtype: str, msg: dict):
        for cb in self._handlers.get(mtype, []):
            try:
                cb(msg)
            except Exception:
                pass
        for cb in self._handlers.get("*", []):
            try:
                cb(msg)
            except Exception:
                pass

    # ── send ──
    def _send_immediate(self, msg: dict) -> bool:
        self.recorder.log("out", msg)
        if not (self.ws and self.connected.is_set()):
            return False
        try:
            with self._send_lock:
                self.ws.send(json.dumps(msg))
            return True
        except Exception:
            return False

    def send(self, msg: dict) -> bool:
        """Queue before authentication, send immediately after — like messageQueue/flushMessageQueue."""
        if not self.authenticated.is_set():
            if len(self._message_queue) >= 200:
                self._message_queue.pop(0)     # the same limit as the browser
            self._message_queue.append(msg)
            return True                        # queued — will be sent after auth
        return self._send_immediate(msg)

    def _flush_message_queue(self):
        queued, self._message_queue = self._message_queue, []
        for m in queued:
            self._send_immediate(m)

    def _reauthenticate(self):
        """Re-send authenticate (same pattern as authErrorRetryTimer in the browser)."""
        if self.session_expired or self.closed_by_user:
            return
        if self.ws and self.connected.is_set() and not self.authenticated.is_set():
            self._send_immediate({"type": "authenticate", "token": self.token})

    def _expire_session(self):
        """Session expired: final disconnect without reconnect (same as the decompiled onmessage)."""
        self.session_expired = True
        self.authenticated.clear()
        self._fail_all_pending("session expired (Invalid or expired session)")
        self._status("session expired — please log in again")
        if self.on_session_expired_cb:
            try:
                self.on_session_expired_cb()
            except Exception:
                pass
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass

    def subscribe(self, topics: list[str]):
        """Same call as the browser: sendMessage({type:"subscribe", topics:[...]})"""
        for t in topics:
            if t not in self._subscribed_topics:
                self._subscribed_topics.append(t)
        return self._send_immediate({"type": "subscribe", "topics": topics})

    def unsubscribe(self, topics: list[str]):
        self._subscribed_topics = [t for t in self._subscribed_topics if t not in topics]
        return self._send_immediate({"type": "unsubscribe", "topics": topics})

    def _resubscribe(self):
        if self._subscribed_topics:
            self._send_immediate({"type": "subscribe", "topics": list(self._subscribed_topics)})

    def _ping_loop(self):
        """Heartbeat every 20s + staleness watchdog: if no pong for more than 90s while
        "connected", the link is actually dead — force-close it so the reconnect loop
        kicks in (same principle as handlePongMissed→forceReconnect in the platform code
        — the channel never sleeps)."""
        while not self.closed_by_user:
            time.sleep(20)
            if self.closed_by_user:
                return
            if not self.connected.is_set():
                continue
            stale_for = time.time() - (self.last_pong or 0)
            if self.last_pong and stale_for > 90 and not self.session_expired:
                self._status(f"no pong for {stale_for:.0f}s — forcing reconnect")
                try:
                    self.ws.close()
                except Exception:
                    pass
            else:
                self._send_immediate({"type": "ping"})

    # ── id-based requests (sendRequest pattern from the browser) ──
    def request(self, msg: dict, timeout: float = 10.0) -> tuple[Optional[dict], Optional[str]]:
        """Send a request message with a unique requestId and wait for the reply (or error).

        Same pattern as the browser: req-<epoch>-<random>, 10s timeout, max 100 pending
        requests. Failure on type "error" or "tradeFailed" (same condition as the
        decompiled onmessage).
        """
        with self._pending_lock:
            if len(self._pending) >= 100:
                return None, "pending request limit exceeded (100)"
            self._req_counter += 1
            rid = f"req-{int(time.time() * 1000)}-{random.randint(1000, 9999)}"
            msg = dict(msg)
            msg["requestId"] = rid
            pr = PendingRequest()
            self._pending[rid] = pr
        ok = self._send_immediate(msg)
        if not ok and not self.authenticated.is_set():
            # queue the message (with requestId) — sent as soon as auth completes
            if len(self._message_queue) >= 200:
                self._message_queue.pop(0)
            self._message_queue.append(msg)
        elif not ok:
            with self._pending_lock:
                self._pending.pop(rid, None)
            return None, "send failed — no connection"
        if not pr.future.wait(timeout):
            with self._pending_lock:
                self._pending.pop(rid, None)
            # push reply without requestId? ProtocolProbe searches incoming messages
            return None, f"timed out ({timeout:.0f}s) with no reply"
        return pr.response, pr.error

    def _fail_all_pending(self, reason: str):
        with self._pending_lock:
            items = list(self._pending.items())
            self._pending.clear()
        for _rid, pr in items:
            pr.error = reason
            pr.future.set()


# ════════════════════════ Trading protocol format-discovery layer ════════════════════════
class CandleData:
    """Unified candle regardless of the server's format."""
    def __init__(self, ts, o, h, l, c, v=None):
        self.ts = float(ts)          # ms or s — normalized at creation
        if self.ts > 1e12:
            self.ts /= 1000.0
        self.o, self.h, self.l, self.c = float(o), float(h), float(l), float(c)
        self.v = float(v) if v is not None else 0.0

    def __repr__(self):
        return f"{ts_to_str(self.ts)} O:{self.o:g} H:{self.h:g} L:{self.l:g} C:{self.c:g}"


def extract_candles(payload: Any) -> list[CandleData]:
    """Search any JSON structure for a candle array (recognizes the common shapes).

    Works on: [[ts,o,h,l,c,v],...] or [{t/time/timestamp,o/open,h/high,l/low,c/close},...]
    """
    def is_num(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool)

    def looks_like_row(row) -> bool:
        if isinstance(row, (list, tuple)):
            nums = [x for x in row if is_num(x)]
            if len(nums) >= 4 and len(row) <= 8:
                # usually ts first or last; OHLC values are relatively close
                vals = nums[1:5] if len(nums) >= 5 else nums
                hi, lo = max(vals), min(vals)
                return hi > 0 and (hi - lo) <= hi * 0.5
        if isinstance(row, dict):
            keys = set(row.keys())
            has_t = keys & {"t", "time", "timestamp", "ts", "openTime", "open_time"}
            for o_ in ("o", "open", "openPrice", "open_price"):
                for c_ in ("c", "close", "closePrice", "close_price"):
                    if o_ in keys and c_ in keys and has_t:
                        return True
        return False

    def from_row(row) -> Optional[CandleData]:
        try:
            if isinstance(row, (list, tuple)):
                nums = [x for x in row if is_num(x)]
                if len(nums) >= 5:
                    ts, o, h, l, c = nums[0], nums[1], nums[2], nums[3], nums[4]
                    return CandleData(ts, o, h, l, c, nums[5] if len(nums) > 5 else 0)
                if len(nums) == 4:  # o,h,l,c without time (rare)
                    o, h, l, c = nums
                    return CandleData(0, o, h, l, c)
            if isinstance(row, dict):
                def pick(d, keys, default=None):
                    for k in keys:
                        if k in d and d[k] is not None:
                            return d[k]
                    return default
                ts = pick(row, ["t", "time", "timestamp", "ts", "openTime", "open_time", "start"], 0)
                o = pick(row, ["o", "open", "openPrice", "open_price"])
                h = pick(row, ["h", "high", "highPrice", "high_price"])
                l = pick(row, ["l", "low", "lowPrice", "low_price"])
                c = pick(row, ["c", "close", "closePrice", "close_price"])
                if None not in (o, h, l, c):
                    return CandleData(ts, o, h, l, c, pick(row, ["v", "volume", "vol"], 0))
        except (TypeError, ValueError):
            return None
        return None

    buckets: list[list] = []

    def scan(node):
        if isinstance(node, list):
            rows = [r for r in node if looks_like_row(r)]
            if len(rows) >= 3:
                buckets.append(rows)
                return
            for item in node:
                scan(item)
        elif isinstance(node, dict):
            for k, v in node.items():
                if isinstance(v, (list, dict)) and k not in ("errors",):
                    scan(v)

    scan(payload)
    if not buckets:
        return []
    rows = max(buckets, key=len)  # largest candidate candle array
    out = []
    for r in rows:
        cd = from_row(r)
        if cd:
            out.append(cd)
    out.sort(key=lambda c: c.ts)
    return out


def extract_closed_trades(payload: Any) -> list[dict]:
    """Extract trades (open/closed) from any structure — searches for arrays of
    trade objects.

    Recognizes a trade by the presence of an asset symbol + amount, or a
    profit/result — and normalizes the common fields.
    """
    found: list[dict] = []

    def looks_trade(d: dict) -> bool:
        keys = set(map(str.lower, d.keys()))
        has_sym = bool(keys & {"symbol", "asset", "pair", "instrument", "market", "ticker"})
        has_amount = bool(keys & {"amount", "stake", "investment", "bet", "value"})
        has_result = bool(keys & {"profit", "pnl", "payout", "result", "outcome", "won",
                                    "win", "loss", "isclosed", "status", "closeprice",
                                    "closeprice", "exitprice", "pl"})
        has_time = bool(keys & {"time", "timestamp", "createdat", "openedat", "opentime",
                                 "closedat", "date", "created"})
        return has_sym and (has_amount or has_result or has_time)

    def norm(d: dict) -> dict:
        keys = {k.lower(): v for k, v in d.items()}
        def pick(*names, default=None):
            for n in names:
                if n in keys and keys[n] is not None:
                    return keys[n]
            return default
        profit = pick("profit", "pnl", "pl", "netprofit", "net")
        if isinstance(profit, str):
            m = re.search(r"(-?[\d.]+)", profit)
            profit = float(m.group(1)) if m else None
        status = pick("status", "state", "outcome", "result")
        won = pick("won", "win", "iswin", "iswon")
        amount = pick("amount", "stake", "investment", "bet")
        try:
            amount = float(amount) if amount is not None else None
        except (TypeError, ValueError):
            amount = None
        if isinstance(status, str):
            sl = status.lower()
            if sl in ("win", "won", "profit", "successful"):
                status = "win"
            elif sl in ("loss", "lost", "lose", "failed"):
                status = "loss"
            elif sl in ("open", "active", "pending", "running"):
                status = "open"
        if isinstance(won, bool):
            status = "win" if won else "loss"
        if status in (None, "") and isinstance(profit, (int, float)):
            status = "win" if profit >= 0 else "loss"
        ts = pick("closedat", "closetime", "time", "timestamp", "createdat", "openedat",
                   "opentime", "date", "created")
        if isinstance(ts, str):
            try:
                ts = float(ts)
            except ValueError:
                ts = None
        if isinstance(ts, (int, float)):
            if ts > 1e12:
                ts /= 1000.0
        return {
            "symbol": pick("symbol", "asset", "pair", "instrument", "market", "ticker",
                           default="?"),
            "direction": pick("direction", "side", "position", "type", default="?"),
            "amount": amount,
            "entry": pick("openprice", "entryprice", "entry", "open", "price",
                          "strikeprice", "strike"),
            "exit": pick("closeprice", "exitprice", "exit", "close", "closevalue"),
            "profit": profit,
            "status": status or "?",
            "time": ts,
            "id": pick("id", "tradeid", "orderid", "dealid"),
            "duration": pick("duration", "durationseconds", "expiryseconds", "expiration"),
            "payout_pct": pick("payoutpercent", "payoutratio", "payout"),
        }

    def walk(node):
        if isinstance(node, list):
            rows = [r for r in node if isinstance(r, dict) and looks_trade(r)]
            if len(rows) >= 1:
                found.extend(rows)
                return
            for item in node:
                walk(item)
        elif isinstance(node, dict):
            if looks_trade(node):
                found.append(node)      # a single trade inside the message (direct dict)
                return
            for v in node.values():
                if isinstance(v, (list, dict)):
                    walk(v)

    walk(payload)
    out = [norm(r) for r in found]
    out = [t for t in out if t["symbol"] != "?" or t["amount"] is not None]
    return out


def extract_assets(payload: Any) -> list[dict]:
    """Extract an asset list from any structure — looks for objects with
    symbol + payout + status."""
    found: list[dict] = []
    seen: set[str] = set()

    def looks(d: dict) -> bool:
        keys = set(map(str.lower, d.keys()))
        has_sym = bool(keys & {"symbol", "asset", "name", "code", "instrument", "pair", "id"})
        has_money = bool(keys & {"payout", "payoutratio", "profit", "profitpercent", "percent",
                                 "returnrate", "payoutpercent", "rate"})
        has_state = bool(keys & {"status", "state", "open", "isopen", "active", "available",
                                 "tradable", "enabled", "availablefor"})
        return has_sym and (has_money or has_state)

    def walk(node):
        if isinstance(node, list):
            for item in node:
                walk(item)
        elif isinstance(node, dict):
            if looks(node):
                sym = node.get("symbol") or node.get("asset") or node.get("name") \
                    or node.get("code") or node.get("instrument") or node.get("pair") or node.get("id")
                if isinstance(sym, str) and sym not in seen:
                    seen.add(sym)
                    found.append(node)
            else:
                for v in node.values():
                    if isinstance(v, (list, dict)):
                        walk(v)

    walk(payload)
    return found


class ProtocolProbe:
    """Tries candidate message formats in order until the server accepts one.

    The "candidates" are built from: the decompiled code patterns (every request
    carries type and requestId), and the behavior of the same platform family
    (Pocket Option/Quotex). The first format the server answers with something
    other than "Unknown message type" is adopted and saved into the profile.
    """

    # ── candles ──
    CANDLE_MSGS: list[Callable] = [
        lambda sym, tf, count, end: {"type": "getCandles", "data": {
            "symbol": sym, "timeframe": tf, "count": count, "end": int(end)}},
        lambda sym, tf, count, end: {"type": "candles", "data": {
            "symbol": sym, "timeframe": tf, "count": count, "end": int(end)}},
        lambda sym, tf, count, end: {"type": "getCandles", "symbol": sym, "timeframe": tf,
                                     "count": count, "end": int(end)},
        lambda sym, tf, count, end: {"type": "getHistory", "data": {
            "symbol": sym, "timeframe": tf, "count": count, "end": int(end)}},
        lambda sym, tf, count, end: {"type": "history", "data": {
            "symbol": sym, "timeframe": tf, "count": count, "end": int(end)}},
        lambda sym, tf, count, end: {"type": "getCandles", "data": {
            "asset": sym, "timeframe": tf, "count": count, "end": int(end)}},
        lambda sym, tf, count, end: {"type": "getChartHistory", "data": {
            "symbol": sym, "interval": tf, "count": count, "end": int(end)}},
    ]

    # ── assets ──
    ASSET_MSGS: list[dict] = [
        {"type": "getAssets"},
        {"type": "assets"},
        {"type": "getSymbols"},
        {"type": "symbols"},
        {"type": "getInstruments"},
        {"type": "getMarkets"},
        {"type": "getAssets", "data": {}},
    ]

    # ── closed trades / history ──
    CLOSED_TRADE_MSGS: list[dict] = [
        {"type": "getTradeHistory"},
        {"type": "tradeHistory"},
        {"type": "getClosedTrades"},
        {"type": "getTradesHistory"},
        {"type": "getTrades", "data": {"status": "closed"}},
        {"type": "trades", "data": {"status": "closed"}},
        {"type": "getTrades"},
        {"type": "trades"},
        {"type": "getTradeHistory", "data": {"accountType": "demo"}},
        {"type": "getTradeHistory", "data": {"limit": 50}},
    ]

    # ── open trades ──
    OPEN_TRADE_MSGS: list[dict] = [
        {"type": "getOpenTrades"},
        {"type": "openTrades"},
        {"type": "getActiveTrades"},
        {"type": "getTrades", "data": {"status": "open"}},
        {"type": "trades", "data": {"status": "open"}},
    ]

    # ── direction value pairs (tried in order when the server rejects the value) ──
    DIRECTION_PAIRS: list[tuple[str, str]] = [
        ("call", "put"),
        ("up", "down"),
        ("buy", "sell"),
        ("higher", "lower"),
        ("rise", "fall"),
        ("1", "0"),
    ]

    # ── trade: candidates with top-level fields first (the actual server reply proved
    #    validation happens on top-level fields: "Missing required fields: symbol, direction, amount")
    TRADE_BUILDERS: list[Callable] = [
        lambda s, d, a, dur: {"type": "placeTrade", "symbol": s, "direction": d,
                              "amount": a, "duration": dur, "accountType": "demo"},
        lambda s, d, a, dur: {"type": "placeTrade", "symbol": s, "direction": d,
                              "amount": a, "durationSeconds": dur, "accountType": "demo"},
        lambda s, d, a, dur: {"type": "openTrade", "symbol": s, "direction": d,
                              "amount": a, "duration": dur, "accountType": "demo"},
        lambda s, d, a, dur: {"type": "openTrade", "data": {
            "symbol": s, "direction": d, "amount": a, "duration": dur,
            "accountType": "demo"}},
        lambda s, d, a, dur: {"type": "trade", "symbol": s, "direction": d,
                              "amount": a, "duration": dur},
        lambda s, d, a, dur: {"type": "createTrade", "symbol": s, "direction": d,
                              "amount": a, "duration": dur, "accountType": "demo"},
        lambda s, d, a, dur: {"type": "placeTrade", "data": {
            "symbol": s, "direction": d, "amount": a, "duration": dur,
            "accountType": "demo"}},
    ]

    # value map for fields the server may demand in "Missing required fields"
    def _trade_field_values(self, s, d, a, dur) -> dict:
        return {
            "symbol": s, "asset": s, "market": s, "instrument": s, "pair": s,
            "direction": d, "side": d, "position": d, "type": d,
            "amount": a, "stake": a, "investment": a, "bet": a, "value": a,
            "duration": dur, "durationseconds": dur, "expiryseconds": dur,
            "expiration": dur, "expiry": dur, "period": dur, "timeframe": dur,
            "accounttype": "demo", "account": "demo", "account_type": "demo",
            "isdemo": True, "demo": True, "isDemo": True,
            "timestamp": int(time.time() * 1000), "time": int(time.time() * 1000),
        }

    def place_trade(self, symbol: str, is_buy: bool, amount: float,
                    duration: int) -> tuple[Optional[dict], Optional[str], str]:
        """Adaptive trade engine: learns from the server's own replies.

        - "Missing required fields: a, b" ⇒ adds the required fields immediately and retries
        - "Invalid direction" (or a rejected direction value) ⇒ switches the direction pair
        - "Unknown message type" ⇒ tries the next format
        - pins the winning format into the profile for next time
        Returns (response, error, winning-format note / diagnostic message).
        """
        d_idx_known = self.profile.get("trade_direction_pair", 0)
        t_idx_known = self.profile.get("trade_msg_index")
        t_order = ([t_idx_known] if isinstance(t_idx_known, int)
                   and 0 <= t_idx_known < len(self.TRADE_BUILDERS)
                   else list(range(len(self.TRADE_BUILDERS))))
        # direction pairs: all of them in order, the saved one first (so we can rotate on rejection)
        d_order = list(range(len(self.DIRECTION_PAIRS)))
        if isinstance(d_idx_known, int) and 0 <= d_idx_known < len(d_order):
            d_order.remove(d_idx_known)
            d_order.insert(0, d_idx_known)

        last_note = ""
        for t_idx in t_order:
            for d_idx in d_order:
                d_buy, d_sell = self.DIRECTION_PAIRS[d_idx]
                d = d_buy if is_buy else d_sell
                msg = self.TRADE_BUILDERS[t_idx](symbol, d, amount, duration)
                # up to 4 adaptation rounds on the same format (the server sometimes
                # teaches the fields one by one)
                for adapt in range(4):
                    resp, err = self.ws.request(msg, timeout=10)
                    note = f"{msg.get('type')} + direction='{d}'"
                    last_note = f"{note}: {err or (resp or {}).get('type')}"
                    if resp is None:
                        if "Unknown message type" in (err or ""):
                            break                      # unknown format — next one
                        return None, f"{note}: {err}", note
                    rerr = str((resp.get("data") or {}).get("error")
                               or (resp.get("data") or {}).get("Error")
                               or resp.get("message") or resp.get("error") or "")
                    if "Unknown message type" in rerr:
                        break
                    if resp.get("type") == "error":
                        low = rerr.lower()
                        # 1) the server teaches us the missing field names — add/mirror and retry
                        #    (extract names from the original text to preserve camelCase)
                        m = re.search(r"[Mm]issing (?:required )?fields?:?\s*(.+)", rerr)
                        if m:
                            wanted = re.findall(r"[a-zA-Z_]+", m.group(1))
                            values = self._trade_field_values(symbol, d, amount, duration)
                            added = False
                            data = msg.get("data") if isinstance(msg.get("data"), dict) \
                                else None
                            # if it demands fields already present at top level, the server
                            # looks inside data — create it
                            if data is None and any(w in msg for w in wanted):
                                data = msg["data"] = {}
                            targets = [msg] + ([data] if data is not None else [])
                            for w in wanted:
                                val = values.get(w, values.get(w.lower()))
                                for target in targets:
                                    if val is not None and w not in target:
                                        target[w] = val
                                        added = True
                                    elif val is None and w in msg and w not in target:
                                        target[w] = msg[w]     # mirror the existing value
                                        added = True
                            if added:
                                continue            # new adaptation round, same format
                        # 2) rejected direction value ⇒ next direction pair
                        if "direction" in low and ("invalid" in low or "must be" in low
                                                    or "not allowed" in low
                                                    or "unknown" in low):
                            break                  # try another direction pair
                        # 3) logical rejection (balance, market closed…) — show it as is
                        return None, f"{note}: {rerr}", note
                    # ✦ trade accepted — pin the format and values
                    self.profile["trade_msg_index"] = t_idx
                    self.profile["trade_direction_pair"] = d_idx
                    self.profile["trade_direction_buy"] = d_buy
                    self.profile["trade_direction_sell"] = d_sell
                    self.profile["trade_msg_shape"] = _shape(resp)
                    self.save_profile()
                    return resp, None, note
        return None, last_note or "all candidate formats exhausted", last_note


    # ── candidate subscription topics for the live price ──
    PRICE_TOPICS: list[Callable] = [
        lambda sym: [f"quotes:{sym}"],
        lambda sym: [f"asset:{sym}"],
        lambda sym: [f"price:{sym}"],
        lambda sym: [f"ticker:{sym}"],
        lambda sym: [f"symbol:{sym}"],
        lambda sym: [f"candles:{sym}"],
        lambda sym: ["quotes"],          # broadcast for all prices
        lambda sym: [f"quotes.{sym}"],
    ]

    def __init__(self, ws: TradoWixWS, profile_path: str = PROFILE_PATH):
        self.ws = ws
        self.profile_path = profile_path
        self.profile: dict[str, Any] = self._load_profile()
        self._price_topic_hit: dict[str, bool] = {}
        self._last_price_msg: dict[str, Any] = {}
        # recent raw messages (to catch server replies that don't echo requestId)
        self.recent: list[dict] = []
        self.ws.on("*", self._note_raw)

    def _note_raw(self, msg: dict):
        self.recent.append(msg)
        if len(self.recent) > 30:
            del self.recent[:15]

    def _extract_around(self, extractor: Callable[[Any], list]) -> list:
        """Run the extractor over the recent raw messages (for replies without requestId)."""
        for m in reversed(self.recent):
            try:
                got = extractor(m)
            except Exception:
                got = []
            if got:
                return got
        return []

    # ── save/load what was discovered ──
    def _load_profile(self) -> dict[str, Any]:
        try:
            with open(self.profile_path, encoding="utf-8") as f:
                return json.load(f)
        except (OSError, ValueError):
            return {}

    def save_profile(self):
        try:
            with open(self.profile_path, "w", encoding="utf-8") as f:
                json.dump(self.profile, f, ensure_ascii=False, indent=1)
        except OSError:
            pass

    # ── candles ──
    def fetch_candles(self, symbol: str, timeframe: str, count: int,
                      end_ms: Optional[float] = None) -> tuple[list[CandleData], Optional[str]]:
        """Fetch candles up to end_ms (milliseconds). Returns (candles, note)."""
        end = end_ms if end_ms is not None else time.time() * 1000
        # if the winning format is already known, use it immediately
        known = self.profile.get("candle_msg_index")
        order = ([known] if isinstance(known, int) and 0 <= known < len(self.CANDLE_MSGS)
                 else None)
        indices = order if order else list(range(len(self.CANDLE_MSGS)))
        for idx in indices:
            mk = self.CANDLE_MSGS[idx]
            msg = mk(symbol, timeframe, count, end)
            self.recent.clear()                      # capture only replies after the request
            resp, err = self.ws.request(msg, timeout=10)
            note = f"format #{idx + 1} ({msg.get('type')})"
            if resp is None:
                if "Unknown message type" in (err or ""):
                    continue  # format doesn't exist — try the next one
                # maybe the server replied with a push message without requestId —
                # search the recent incoming messages
                candles = self._extract_around(extract_candles)
                if candles:
                    self.profile["candle_msg_index"] = idx
                    self.profile["server_candle_count"] = len(candles)
                    self.save_profile()
                    return candles, None
                return [], f"{note}: {err}"
            if (resp.get("type") == "error"
                    and "Unknown message type" in str(resp.get("data", {}).get("error", ""))):
                continue
            candles = extract_candles(resp) or self._extract_around(extract_candles)
            self.profile["candle_msg_index"] = idx
            self.profile["last_candle_reply_shape"] = _shape(resp)
            self.profile["server_candle_count"] = len(candles)
            self.save_profile()
            if not candles:
                return [], (f"{note}: the server accepted the request but no candles were "
                            f"recognized in the reply (shape: {_shape(resp)}). "
                            f"Check tradowix_traffic.jsonl")
            return candles, None
        return [], "all candidate formats exhausted — check the traffic log and share it for tuning"

    # ── assets ──
    def fetch_assets(self) -> tuple[list[dict], Optional[str]]:
        known = self.profile.get("asset_msg_index")
        indices = [known] if isinstance(known, int) and 0 <= known < len(self.ASSET_MSGS) \
            else list(range(len(self.ASSET_MSGS)))
        for idx in indices:
            msg = dict(self.ASSET_MSGS[idx])
            resp, err = self.ws.request(msg, timeout=10)
            note = f"format #{idx + 1} ({msg.get('type')})"
            if resp is None:
                if "Unknown message type" in (err or ""):
                    continue
                return [], f"{note}: {err}"
            if (resp.get("type") == "error"
                    and "Unknown message type" in str(resp.get("data", {}).get("error", ""))):
                continue
            assets = extract_assets(resp)
            self.profile["asset_msg_index"] = idx
            self.profile["asset_reply_shape"] = _shape(resp)
            self.save_profile()
            if not assets:
                return [], (f"{note}: the server accepted the request but no assets were "
                            f"found in the reply (shape: {_shape(resp)})")
            return assets, None
        return [], "all asset request formats exhausted"

    # ── closed/open trades (same self-discovery principle) ──
    def _fetch_trade_list(self, msgs: list[dict], profile_key: str,
                          extractor: Callable[[Any], list]) -> tuple[list[dict], Optional[str]]:
        known = self.profile.get(profile_key)
        order = [known] if isinstance(known, int) and 0 <= known < len(msgs) \
            else list(range(len(msgs)))
        for idx in order:
            msg = dict(msgs[idx])
            self.recent.clear()
            resp, err = self.ws.request(msg, timeout=10)
            note = f"format #{idx + 1} ({msg.get('type')})"
            if resp is None:
                if "Unknown message type" in (err or ""):
                    continue
                rows = self._extract_around(extractor)
                if rows:
                    self.profile[profile_key] = idx
                    self.save_profile()
                    return rows, None
                return [], f"{note}: {err}"
            if (resp.get("type") == "error"
                    and "Unknown message type" in str(resp.get("data", {}).get("error", ""))):
                continue
            rows = extractor(resp) or self._extract_around(extractor)
            self.profile[profile_key] = idx
            self.profile[f"{profile_key}_shape"] = _shape(resp)
            self.save_profile()
            return rows, None
        return [], "all candidate formats exhausted"

    def fetch_closed_trades(self) -> tuple[list[dict], Optional[str]]:
        return self._fetch_trade_list(self.CLOSED_TRADE_MSGS, "closed_trades_msg_index",
                                      extract_closed_trades)

    def fetch_open_trades(self) -> tuple[list[dict], Optional[str]]:
        return self._fetch_trade_list(self.OPEN_TRADE_MSGS, "open_trades_msg_index",
                                      extract_closed_trades)

    # ── live price: subscribe + capture ──
    def watch_price(self, symbol: str, on_update: Callable[[dict], None]) -> list[str]:
        """Subscribe to the candidate price topics and record the last message per topic."""
        known: Optional[list[str]] = self.profile.get("price_topic", {}).get(symbol)
        if known:
            self.ws.subscribe(known)
            self.ws.on("*", on_update)
            return known
        # while probing we record every incoming message — a single one reveals the
        # working topic
        self.ws.on("*", lambda m: self.note_price_message(symbol, m))
        topics: list[str] = []
        for mk in self.PRICE_TOPICS:
            topics = mk(symbol)
            self.ws.subscribe(topics)
            time.sleep(1.2)          # short window for the server to push data
            if self._price_topic_hit.get(symbol):
                self.profile.setdefault("price_topic", {})[symbol] = topics
                self.save_profile()
                self.ws.on("*", on_update)
                return topics
        self.ws.on("*", on_update)
        return topics

    def note_price_message(self, symbol: str, msg: dict):
        """Marks messages carrying an actual price — called from the star handler."""
        mtype = msg.get("type", "")
        if mtype in ("error", "pong", "timeSync", "authRequired"):
            return
        s = json.dumps(msg, ensure_ascii=False)
        if symbol.lower() not in s.lower():
            return
        # a positive numeric value under a known price key is enough
        def has_price(node) -> bool:
            if isinstance(node, dict):
                for k, v in node.items():
                    if k.lower() in ("price", "quote", "last", "lastprice", "value", "rate",
                                     "currentprice", "ask", "bid") \
                            and isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                        return True
                    if isinstance(v, (dict, list)) and has_price(v):
                        return True
            elif isinstance(node, list):
                return any(has_price(x) for x in node)
            return False
        if has_price(msg):
            self._price_topic_hit[symbol] = True
            self._last_price_msg[symbol] = msg


def _shape(x: Any, depth: int = 0) -> str:
    """Short summary of a JSON structure's shape (no values) for diagnosing replies."""
    if depth > 3:
        return "…"
    if isinstance(x, dict):
        return "{" + ",".join(f"{k}:{_shape(v, depth + 1)}" for k, v in list(x.items())[:12]) + "}"
    if isinstance(x, list):
        return f"[{len(x)}×{_shape(x[0], depth + 1) if x else ''}]"
    return type(x).__name__


# ════════════════════════ Interactive app ════════════════════════
class TradoWixApp:
    def __init__(self):
        self.recorder = TrafficRecorder()
        self.auth = TradoWixAuth(self.recorder)
        self.ws: Optional[TradoWixWS] = None
        self.probe: Optional[ProtocolProbe] = None
        self.live_prices: dict[str, float] = {}
        self.live_assets: list[dict] = []
        self.asset_symbols: list[str] = list(FALLBACK_ASSETS)
        self._running = True
        self._status_line = ""

    # ─────────── welcome & login ───────────
    def banner(self):
        print(f"""{C.BG_DARK}{C.CYAN}{C.BOLD}
  ████████╗██████╗ ██╗   ██╗ █████╗ ██████╗ ███████╗██╗    ██╗
  ╚══██╔══╝██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝██║    ██║
     ██║   ██████╔╝██║   ██║███████║██║  ██║█████╗  ██║ █╗ ██║
     ██║   ██╔══██╗╚██╗ ██╔╝██╔══██║██║  ██║██╔══╝  ██║███╗██║
     ██║   ██║  ██║ ╚████╔╝ ██║  ██║██████╔╝███████╗╚███╔███╔╝
     ╚═╝   ╚═╝  ╚═╝  ╚═══╝  ╚═╝  ╚═╝╚═════╝ ╚══════╝ ╚══╝╚══╝ {C.RESET}
  {C.BOLD}{APP_NAME} v{APP_VERSION} — professional terminal client for TradoWix{C.RESET}
  {C.DIM}Protocol matches the platform: REST + wss://api.tradowix.com/ws{C.RESET}
  {C.DIM}Every message is logged to tradowix_traffic.jsonl for review{C.RESET}
""")

    def do_login(self) -> bool:
        print(f"{C.BOLD}— Log in to your TradoWix account —{C.RESET}")
        print(f"{C.DIM}(password is hidden while typing — a demo account is enough){C.RESET}\n")

        def ask_manual() -> tuple[str, str]:
            email = input("Email: ").strip()
            if not email:
                return "", ""
            password = getpass.getpass("Password: ")
            return email, password

        # saved credentials? one Enter logs straight in
        saved = load_credentials()
        email = password = ""
        if saved:
            print(f"{C.CYAN}Saved account: {saved['email']}{C.RESET}")
            if confirm("Log in with the saved credentials?", default_yes=True):
                email, password = saved["email"], saved["password"]
        if not email:
            email, password = ask_manual()
            if not email or not password:
                return False

        def ask_2fa() -> str:
            print(f"{C.YELLOW}Account is protected by two-factor auth — enter the code (from Google Authenticator):{C.RESET}")
            return input("2FA code: ").strip()

        ok = self.auth.login(email, password, interactive_2fa=ask_2fa)
        if not ok and saved and email == saved["email"]:
            # the saved password was rejected (changed?) — enter new ones in the same run
            print(f"{C.YELLOW}(saved credentials were rejected — enter them manually){C.RESET}\n")
            email, password = ask_manual()
            if not email or not password:
                return False
            ok = self.auth.login(email, password, interactive_2fa=ask_2fa)
        if not ok:
            return False

        # persist the working credentials for next time
        if save_credentials(email, password):
            print(f"{C.DIM}(credentials saved for next time — {CREDENTIALS_PATH}){C.RESET}")

        # session check + balance (REST with the cookie — exactly like the browser)
        me = self.auth.me()
        bal = self.auth.balance()
        if bal:
            self._print_balance(bal)

        # open the live-data channel
        print(f"\n{C.DIM}… opening WebSocket channel: {WS_URL}{C.RESET}")
        # session cookies are also sent in the WS handshake — exactly like the browser
        try:
            cookie_header = "; ".join(f"{c.name}={c.value}" for c in self.auth.http.cookies)
        except Exception:
            cookie_header = ""
        self.ws = TradoWixWS(
            token=self.auth.session_token,
            recorder=self.recorder,
            on_ready=self._on_ws_ready,
            on_status=self._on_ws_status,
            on_session_expired=self._on_session_expired,
            # same UA for REST and WS — the session may be tied to the fingerprint
            user_agent=self.auth.http.headers.get("User-Agent", "Mozilla/5.0"),
            cookie_header=cookie_header,
        )
        self.probe = ProtocolProbe(self.ws)
        self.ws.run_forever(threaded=True)

        # wait for authentication (the literal order: authRequired → authenticate → authenticated)
        deadline = time.time() + 15
        while time.time() < deadline and not self.ws.authenticated.is_set():
            time.sleep(0.25)
        if not self.ws.authenticated.is_set():
            if self.ws.session_expired:
                print(f"{C.RED}✗ The server rejected the session (Invalid or expired session).{C.RESET}")
            else:
                print(f"{C.RED}⚠ Data-channel authentication did not complete within 15 seconds.{C.RESET}")
                print(f"{C.DIM}Check the log: {TRAFFIC_LOG} — and share it to tune the format immediately.{C.RESET}")
            return False
        print(f"{C.GREEN}✓ Data channel authenticated and connected (authenticated){C.RESET}")
        return True

    def _on_session_expired(self):
        """Session expired mid-use — show a notice in the menu (option L to log in again)."""
        self._status_line = "session expired — press L in the main menu to log in again"

    def _on_ws_ready(self):
        # after ready, fetch the assets immediately (if possible) to prepare the asset list
        try:
            assets, err = self.probe.fetch_assets()
            if assets:
                self.live_assets = assets
                syms = []
                for a in assets:
                    s = a.get("symbol") or a.get("asset") or a.get("name") or a.get("code")
                    if isinstance(s, str) and s:
                        syms.append(s)
                if syms:
                    self.asset_symbols = syms
        except Exception:
            pass

    def _on_ws_status(self, s: str):
        self._status_line = s

    def _print_balance(self, bal: dict):
        """Print the balance from any common shape {demoBalance, balance} or {demo:{},real:{}}."""
        def fmt(v):
            try:
                return f"{float(v):,.2f}"
            except (TypeError, ValueError):
                return str(v)
        demo = bal.get("demoBalance", bal.get("demo", {}).get("balance") if isinstance(bal.get("demo"), dict) else None)
        real = bal.get("balance", bal.get("real", {}).get("balance") if isinstance(bal.get("real"), dict) else None)
        cur = bal.get("currency") or bal.get("demoCurrency") or "$"
        print(f"{C.GREEN}Your balance — demo: {fmt(demo) if demo is not None else '?'} {cur}"
              f"{C.RESET}{C.DIM} | real: {fmt(real) if real is not None else '?'}{C.RESET}")

    # ─────────── main menu ───────────
    def main_menu(self):
        while self._running:
            print(f"""
{C.BG_DARK}{C.BOLD}═════════════ MAIN MENU ═════════════{C.RESET}
 {C.BOLD}1){C.RESET} Live prices  {C.BOLD}2){C.RESET} Asset list (payout + status)
 {C.BOLD}3){C.RESET} Historical candles (scroll back in batches)
 {C.BOLD}4){C.RESET} Place BUY/SELL trade {C.BOLD}(demo account){C.RESET}
 {C.BOLD}5){C.RESET} Open & pending trades (create/cancel pending order)
 {C.BOLD}6){C.RESET} Balance + demo account settings
 {C.BOLD}7){C.RESET} Channel status + recent messages log
 {C.BOLD}8){C.RESET} Closed trades & results (WIN/LOSS)
 {C.BOLD}L){C.RESET} Log in again (when the session expires)
 {C.BOLD}0){C.RESET} Exit
{C.DIM}Status: {self._status_line or '—'} | messages received: {self.ws.messages_in if self.ws else 0} | server clock offset: {(self.ws.server_offset_ms if self.ws else 0):+.0f}ms{C.RESET}""")
            choice = input("Select command > ").strip()
            actions = {
                "1": self.cmd_live_price,
                "2": self.cmd_assets,
                "3": self.cmd_candles,
                "4": self.cmd_trade,
                "5": self.cmd_trades_list,
                "6": self.cmd_balance,
                "7": self.cmd_channel,
                "8": self.cmd_closed_trades,
                "l": self.cmd_relogin,
                "L": self.cmd_relogin,
                "0": self.cmd_exit,
            }
            fn = actions.get(choice)
            if fn:
                try:
                    fn()
                except KeyboardInterrupt:
                    print(f"\n{C.YELLOW}(cancelled){C.RESET}")
                except Exception as e:  # noqa: BLE001
                    print(f"{C.RED}unexpected error: {e}{C.RESET}")

    # ─────────── 1) live prices (non-stop stream) ───────────
    def cmd_live_price(self):
        sym = choose_from_list("Live price — choose asset:", self.asset_symbols)
        if not sym:
            return
        print(f"\n{C.CYAN}— LIVE PRICE: {sym} — (Ctrl+C to return to the menu){C.RESET}")
        print(f"{C.DIM}The stream never stops: a silence watchdog resubscribes automatically,"
              f" and the channel reconnects by itself on any drop.{C.RESET}")

        last_tick = {"t": time.time()}
        last_price = {"p": None}
        ticks = {"n": 0}
        resub_count = {"n": 0}
        hi = {"v": None}
        lo = {"v": None}

        def on_msg(msg: dict):
            price = self._find_price(msg)
            if price is None:
                return
            s = json.dumps(msg, ensure_ascii=False)
            low = s.lower()
            # the message is ours if it mentions our symbol, or is a bare price
            # with no other asset symbol
            if sym.lower() not in low:
                if re.search(r'"(symbol|asset|pair|instrument|market|ticker|code)"\s*:', low):
                    return
            last_tick["t"] = time.time()
            ticks["n"] += 1
            prev = last_price["p"]
            last_price["p"] = price
            self.live_prices[sym] = price
            hi["v"] = price if hi["v"] is None else max(hi["v"], price)
            lo["v"] = price if lo["v"] is None else min(lo["v"], price)
            delta = (price - prev) if prev is not None else 0.0
            arrow = "▲" if delta > 0 else ("▼" if delta < 0 else "=")
            spread = (hi["v"] - lo["v"]) if (hi["v"] is not None and lo["v"] is not None) else 0
            print(f"  [{now_str()}] {sym:<14} {C.GREEN}{price:g}{C.RESET} {arrow}"
                  f"  Δ{delta:+g}  HI {hi['v']:g} LO {lo['v']:g} RNG {spread:g}"
                  f"  ticks {ticks['n']}" + " " * 8, end="\r")

        topics = self.probe.watch_price(sym, on_msg)
        print(f"{C.DIM}Subscription topics: {topics}{C.RESET}")
        try:
            while True:                      # ← no time limit — the stream never sleeps
                time.sleep(1.0)
                silent_for = time.time() - last_tick["t"]
                if silent_for > 12 and not self.ws.session_expired:
                    # silence watchdog: resubscribe + request an explicit quote
                    resub_count["n"] += 1
                    last_tick["t"] = time.time()          # prevent blind re-triggering
                    print(f"\n{C.YELLOW}[watchdog] no data for {silent_for:.0f}s"
                          f" — resubscribing ({resub_count['n']}){C.RESET}")
                    self.ws._resubscribe()
                    self.ws.send({"type": "getQuote", "data": {"symbol": sym}})
                    self.ws.send({"type": "getPrice", "data": {"symbol": sym}})
                    self.ws.send({"type": "subscribe", "topics": [t for t in topics]})
                if not self.ws.authenticated.is_set() and not self.ws.session_expired:
                    print(f"{C.YELLOW}[reconnecting… the channel is reconnecting by itself —"
                          f" the stream will resume automatically]{C.RESET}")
                    time.sleep(2)
        except KeyboardInterrupt:
            pass
        print(f"\n{C.DIM}(stream stopped on request — ticks: {ticks['n']} | HI {hi['v']} | LO {lo['v']})"
              f"{C.RESET}")

    def _find_price(self, msg: dict) -> Optional[float]:
        """Extract a price value from any common message shape (nested and arrays included)."""
        keys = ("price", "quote", "last", "lastPrice", "value", "rate", "currentPrice",
                "ask", "bid", "close", "c")

        def scan(node, depth=0) -> Optional[float]:
            if depth > 3:
                return None
            if isinstance(node, dict):
                for k in keys:
                    v = node.get(k)
                    if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                        return float(v)
                for v in node.values():
                    if isinstance(v, (dict, list)):
                        r = scan(v, depth + 1)
                        if r:
                            return r
            elif isinstance(node, list):
                for x in node:
                    r = scan(x, depth + 1)
                    if r:
                        return r
            return None

        return scan(msg)

    # ─────────── 2) asset list (precise English display) ───────────
    def cmd_assets(self):
        print(f"\n{C.CYAN}— ASSET LIST (payout % + status) —{C.RESET}")
        assets, err = self.probe.fetch_assets()
        if not assets:
            print(f"{C.YELLOW}Could not fetch the live list from the server: {err}{C.RESET}")
            print(f"{C.DIM}Showing the reference list from the decompiled code "
                  f"(no live payouts):{C.RESET}\n")
            for i, a in enumerate(FALLBACK_ASSETS, 1):
                print(f"  {i:3d}. {a}", end="  |" if i % 4 else "\n")
            print()
            return
        self.live_assets = assets
        rows = self._normalize_assets(assets)
        filt = input(f"{C.DIM}Filter by name (Enter = all): {C.RESET}").strip().upper()
        if filt:
            rows = [r for r in rows if filt in r["symbol"].upper()]
        print(f"\n{C.BOLD}  {'#':>4}  {'SYMBOL':<18} {'PAYOUT%':>8}  {'STATUS':<8}{C.RESET}")
        print("  " + "─" * 46)
        n_open = 0
        for i, r in enumerate(rows, 1):
            payout = r["payout"]
            state = r["state"]
            if state == "OPEN":
                n_open += 1
            pc = C.GREEN if payout and payout >= 80 else (C.YELLOW if payout else C.DIM)
            sc = C.GREEN if state == "OPEN" else (C.RED if state == "CLOSED" else C.DIM)
            print(f"  {i:>4}. {r['symbol']:<18} {pc}{(f'{payout:g}' if payout else '—'):>8}{C.RESET}"
                  f"  {sc}{state:<8}{C.RESET}")
        print("  " + "─" * 46)
        print(f"{C.DIM}  Total: {len(rows)} | Open: {n_open} | Closed/Unknown: {len(rows) - n_open}"
              f" | Sorted by payout%{C.RESET}")
        # precise raw details for a single asset
        want = input(f"{C.DIM}SYMBOL for full raw details (Enter = back): {C.RESET}").strip().upper()
        if want:
            for a in assets:
                sym = str(a.get("symbol") or a.get("asset") or a.get("name")
                          or a.get("code") or a.get("instrument") or a.get("pair") or "")
                if sym.upper() == want:
                    print(json.dumps(a, ensure_ascii=False, indent=1)[:2000])
                    return
            print(f"{C.YELLOW}Not found in the current list.{C.RESET}")

    def _normalize_assets(self, assets: list[dict]) -> list[dict]:
        def pick(d, keys, default=None):
            for k in keys:
                if k in d and d[k] is not None:
                    return d[k]
            return default
        rows = []
        for a in assets:
            sym = str(pick(a, ["symbol", "asset", "name", "code", "instrument", "pair", "id"], "?"))
            payout = pick(a, ["payout", "payoutRatio", "payoutPercent", "profit", "profitPercent",
                              "returnRate", "rate"], None)
            if isinstance(payout, str):
                m = re.search(r"([\d.]+)", payout)
                payout = float(m.group(1)) if m else None
            if isinstance(payout, (int, float)):
                payout = float(payout)
                if payout <= 1:      # 0.92 = relative form
                    payout *= 100
                payout = round(payout, 1)
            state_raw = pick(a, ["status", "state", "isOpen", "open", "active", "tradable",
                                 "enabled", "available"], None)
            if isinstance(state_raw, bool):
                state = "OPEN" if state_raw else "CLOSED"
            elif isinstance(state_raw, str):
                s = state_raw.lower()
                state = "OPEN" if s in ("open", "active", "available", "true", "tradable",
                                        "enabled") \
                    else "CLOSED" if s in ("closed", "inactive", "unavailable", "false",
                                          "disabled", "off") else state_raw.upper()
            elif isinstance(state_raw, (int, float)):
                state = "OPEN" if state_raw else "CLOSED"
            else:
                state = "?"
            rows.append({"symbol": sym, "payout": payout, "state": state})
        rows.sort(key=lambda r: (-(r["payout"] or 0), r["symbol"]))
        return rows

    # ─────────── 3) historical candles with pagination ───────────
    def cmd_candles(self):
        sym = choose_from_list("Choose asset (e.g. EURUSD-OTC or BTCUSD):", self.asset_symbols)
        if not sym:
            return
        tf = input_default("Timeframe", "M1").upper()
        if tf not in TIMEFRAMES:
            print(f"{C.RED}Unknown timeframe. Available: {', '.join(TIMEFRAMES)}{C.RESET}")
            return
        count = input_default("Candles per batch", "300")
        try:
            count = max(10, min(int(float(count)), 5000))
        except ValueError:
            count = 300

        tf_minutes = TIMEFRAMES[tf]
        end_ms: Optional[float] = None   # None = now
        candles: list[CandleData] = []

        def load():
            nonlocal candles, end_ms
            print(f"{C.DIM}… fetching candles (end: "
                  f"{ts_to_str((end_ms or time.time()*1000)/1000)})…{C.RESET}")
            candles, err = self.probe.fetch_candles(sym, tf, count, end_ms)
            if err:
                print(f"{C.RED}{err}{C.RESET}")
                return False
            if candles:
                n = len(candles)
                print(f"{C.GREEN}✓ received {n} candles from the server"
                      f"{f' (requested {count})' if n != count else ''}{C.RESET}")
                self._show_candles(sym, tf, candles)
            return bool(candles)

        if not load():
            return

        # ── scroll back/forward loop ──
        while True:
            print(f"""
{C.BOLD}Scroll:{C.RESET} {C.YELLOW}b{C.RESET}=older batch ({count} candles) | {C.YELLOW}f{C.RESET}=newer batch | {C.YELLOW}1d{C.RESET}=1 day back | {C.YELLOW}2d{C.RESET}=2 days back | {C.YELLOW}5d{C.RESET}=5 days
      {C.YELLOW}gd{C.RESET}=go to a specific date | {C.YELLOW}s{C.RESET}=save CSV | {C.YELLOW}m{C.RESET}=change batch size | {C.YELLOW}q{C.RESET}=quit""")
            cmd = input("scroll > ").strip().lower()
            if cmd in ("q", ""):
                return
            if not candles:
                return
            span_ms = candles[-1].ts * 1000 - candles[0].ts * 1000
            if cmd == "b":
                end_ms = candles[0].ts * 1000
            elif cmd == "f":
                end_ms = candles[-1].ts * 1000 + span_ms
                if end_ms > time.time() * 1000:
                    end_ms = None
            elif cmd == "m":
                count = max(10, min(int(float(input_default("Candles", str(count)))), 5000))
                continue
            elif cmd == "s":
                self._save_candles_csv(sym, tf, candles)
                continue
            elif cmd == "gd":
                dstr = input("End date (YYYY-MM-DD [HH:MM]): ").strip()
                try:
                    dt = datetime.strptime(dstr, "%Y-%m-%d %H:%M")
                except ValueError:
                    try:
                        dt = datetime.strptime(dstr, "%Y-%m-%d")
                    except ValueError:
                        print(f"{C.RED}Unrecognized date{C.RESET}")
                        continue
                end_ms = dt.timestamp() * 1000
            elif re.fullmatch(r"(\d+(?:\.\d+)?)d", cmd):
                days = float(cmd[:-1])
                end_ms = candles[0].ts * 1000 - days * 86400 * 1000
            elif cmd == "":
                return
            else:
                print(f"{C.DIM}Unknown command{C.RESET}")
                continue
            load()

    def _show_candles(self, sym: str, tf: str, candles: list[CandleData]):
        print(f"\n{C.BOLD}— {sym} [{tf}] candles — newest first (last 20) —{C.RESET}")
        for cd in candles[-20:][::-1]:
            color = C.GREEN if cd.c >= cd.o else C.RED
            print(f"  {ts_to_str(cd.ts)}  {color}O:{cd.o:g} H:{cd.h:g} "
                  f"L:{cd.l:g} C:{cd.c:g}{C.RESET}"
                  + (f"  V:{cd.v:g}" if cd.v else ""))
        # quick stats
        ups = sum(1 for c in candles if c.c >= c.o)
        first, last = candles[0], candles[-1]
        chg = (last.c / first.c - 1) * 100 if first.c else 0
        print(f"{C.DIM}  Range: {ts_to_str(first.ts)} → {ts_to_str(last.ts)}"
              f" | bullish {ups}/{len(candles)} ({ups/len(candles)*100:.0f}%)"
              f" | period change: {chg:+.3f}%{C.RESET}")

    def _save_candles_csv(self, sym: str, tf: str, candles: list[CandleData]):
        safe = re.sub(r"[^A-Za-z0-9_-]+", "_", f"{sym}_{tf}")
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            f"candles_{safe}_{int(time.time())}.csv")
        with open(path, "w", encoding="utf-8") as f:
            f.write("timestamp,datetime,open,high,low,close,volume\n")
            for c in candles:
                f.write(f"{int(c.ts)},{ts_to_str(c.ts)},{c.o},{c.h},{c.l},{c.c},{c.v}\n")
        print(f"{C.GREEN}✓ saved {len(candles)} candles to: {path}{C.RESET}")

    # ─────────── 4) place a trade (demo account) ───────────
    def cmd_trade(self):
        print(f"\n{C.CYAN}— Place a trade on the demo account —{C.RESET}")
        bal = self.auth.balance()
        if bal:
            self._print_balance(bal)

        sym = choose_from_list("Asset:", self.asset_symbols)
        if not sym:
            return
        direction = input("Direction  [b]=buy/up  [s]=sell/down: ").strip().lower()
        if direction not in ("b", "s", "buy", "sell"):
            print(f"{C.RED}Invalid direction{C.RESET}")
            return
        is_buy = direction in ("b", "buy")
        try:
            amount = float(input_default("Amount in USD", "10"))
            assert amount > 0
        except (ValueError, AssertionError):
            print(f"{C.RED}Invalid amount{C.RESET}")
            return
        print(f"{C.DIM}Common expiry durations: {', '.join(self._human_dur(d) for d in DURATIONS[:7])}{C.RESET}")
        dur_raw = input_default("Duration (seconds or 1m/2m/5m/1h)", "60")
        try:
            duration = self._parse_duration(dur_raw)
            assert duration > 0
        except (ValueError, AssertionError):
            print(f"{C.RED}Invalid duration{C.RESET}")
            return

        print(f"\n{C.BOLD}Trade review:{C.RESET}")
        print(f"  Asset: {sym} | Direction: {'BUY ↑' if is_buy else 'SELL ↓'}"
              f" | Amount: ${amount:g} | Duration: {self._human_dur(duration)}"
              f" | Type: demo")
        if not confirm("Execute the trade now?"):
            print(f"{C.DIM}(cancelled){C.RESET}")
            return

        # ── adaptive engine: learns the fields from the server's own replies ──
        # (an actual live server reply: "Missing required fields: symbol, direction, amount"
        #  ⇒ the first candidate now carries exactly these fields at top level)
        resp, err, note = self.probe.place_trade(sym, is_buy, amount, duration)
        if resp is None:
            print(f"{C.RED}✗ Trade NOT executed — {err}{C.RESET}")
            print(f"{C.DIM}Check the log: {TRAFFIC_LOG}{C.RESET}")
            return
        print(f"{C.GREEN}✓ Trade executed via: {note}{C.RESET}")
        trade_id = None
        entry = None
        try:
            data = resp.get("data") if isinstance(resp.get("data"), dict) else resp
            for k in ("tradeId", "id", "orderId", "dealId"):
                if data.get(k):
                    trade_id = str(data.get(k))
                    break
            entry = self._find_price(resp)
        except Exception:
            pass
        if trade_id:
            print(f"  Trade ID: {trade_id}"
                  + (f" | entry price: {entry:g}" if entry else ""))
        self._watch_trade_result(sym, trade_id, duration)

    def _watch_trade_result(self, sym: str, trade_id: Optional[str], duration: int):
        """Track the trade result live: shows the running price + the result the
        moment it arrives."""
        print(f"\n{C.DIM}— Tracking the trade (Ctrl+C to skip live tracking) —{C.RESET}")
        done = {"hit": False}

        def on_msg(msg: dict):
            mtype = str(msg.get("type", ""))
            s = json.dumps(msg, ensure_ascii=False)
            mine = (trade_id and trade_id in s) or \
                   (sym.lower() in s.lower() and mtype.lower() in
                    ("tradeclosed", "tradesettled", "traderesult", "tradewon", "tradelost",
                     "tradeupdate", "tradeexpired", "closetrade", "positionclosed",
                     "tradeupdated"))
            if not mine:
                return
            rows = extract_closed_trades(msg)
            for t in rows:
                if trade_id and str(t.get("id")) != trade_id and t.get("symbol", "").lower() != sym.lower():
                    continue
                profit = t.get("profit")
                status = t.get("status")
                exit_p = t.get("exit")
                if profit is not None or status in ("win", "loss"):
                    done["hit"] = True
                    won = (status == "win" or (profit or 0) >= 0)
                    col = C.GREEN if won else C.RED
                    word = "WIN ✓" if won else "LOSS ✗"
                    print(f"\n{col}{C.BOLD}★ TRADE RESULT: {word}"
                          + (f" | profit: ${profit:+.2f}" if profit is not None else "")
                          + (f" | close price: {exit_p:g}" if exit_p else "")
                          + f"{C.RESET}")
                    print(f"{C.DIM}Full reply: {s[:400]}{C.RESET}")
                    return

        self.ws.on("*", on_msg)
        try:
            deadline = time.time() + duration + 90     # 90s grace after expiry
            last_price = {"p": None}
            while time.time() < deadline and not done["hit"]:
                time.sleep(0.5)
                p = self.live_prices.get(sym) or self._find_price(
                    self.probe._last_price_msg.get(sym, {}))
                if p is not None and p != last_price["p"]:
                    last_price["p"] = p
                    print(f"  [{now_str()}] {sym} = {p:g}", end="\r")
        except KeyboardInterrupt:
            pass
        finally:
            try:
                self.ws._handlers["*"].remove(on_msg)
            except (KeyError, ValueError):
                pass
        if not done["hit"]:
            print(f"\n{C.YELLOW}No result message arrived within the timeout — check option 8"
                  f" (closed trades) to fetch the result.{C.RESET}")

    @staticmethod
    def _parse_duration(raw: str) -> int:
        raw = raw.strip().lower()
        m = re.fullmatch(r"(\d+)\s*([smhd]?)", raw)
        if not m:
            raise ValueError("bad")
        n, unit = int(m.group(1)), m.group(2) or "s"
        return n * {"s": 1, "m": 60, "h": 3600, "d": 86400}[unit]

    @staticmethod
    def _human_dur(sec: int) -> str:
        if sec < 60:
            return f"{sec}s"
        if sec < 3600:
            return f"{sec // 60}m"
        if sec < 86400:
            h, m = divmod(sec, 3600)
            return f"{h}h" + (f"{m // 60}m" if m >= 60 else "")
        return f"{sec // 86400}d"

    # ─────────── 5) open & pending trades ───────────
    def cmd_trades_list(self):
        print(f"""
{C.BOLD}Trades:{C.RESET}
 {C.BOLD}1){C.RESET} Open (live) trades
 {C.BOLD}2){C.RESET} Create pending/deferred order (Pending Trade)
 {C.BOLD}3){C.RESET} Cancel a pending order
 {C.BOLD}4){C.RESET} Recent trade messages from the channel
 {C.BOLD}0){C.RESET} Back""")
        c = input("> ").strip()
        if c == "1":
            rows, err = self.probe.fetch_open_trades()
            if rows:
                self._print_trade_table(rows)
            else:
                print(f"{C.YELLOW}Could not fetch open trades: {err or 'no reply'}{C.RESET}"
                      f"{C.DIM} — try option 4 (trade messages log).{C.RESET}")
        elif c == "2":
            self._create_pending()
        elif c == "3":
            self._cancel_pending()
        elif c == "4":
            self._show_trades_from_log()

    # ─────────── 8) closed trades (results) ───────────
    def cmd_closed_trades(self):
        print(f"\n{C.CYAN}— Closed trades & results —{C.RESET}")
        rows, err = self.probe.fetch_closed_trades()
        if not rows:
            # fallback via REST (if a history endpoint exists)
            rows = self._closed_trades_rest()
        if not rows:
            print(f"{C.YELLOW}Could not fetch the closed-trades history: {err or 'no reply'}{C.RESET}")
            print(f"{C.DIM}Tip: place a demo trade (option 4) and its result will be tracked live,"
                  f" then share {TRAFFIC_LOG} to tune the history format.{C.RESET}")
            return
        self._print_trade_table(rows)

    def _closed_trades_rest(self) -> list[dict]:
        """Try common REST paths for the trade history (with the session cookie) —
        404 means nothing."""
        out: list[dict] = []
        for path in ("/api/user/trades", "/api/user/trades/history",
                     "/api/trades", "/api/trades/history", "/api/user/history"):
            try:
                r = self.auth.http.get(BASE_URL + path, timeout=8)
            except Exception:
                continue
            if r.status_code != 200:
                continue
            try:
                data = r.json()
            except ValueError:
                continue
            out = extract_closed_trades(data)
            if out:
                print(f"{C.DIM}(fetched via REST: {path}){C.RESET}")
                break
        return out

    @staticmethod
    def _print_trade_table(rows: list[dict]):
        """Precise English trade table: TIME | SYMBOL | DIR | AMOUNT | ENTRY→EXIT | RESULT."""
        def fnum(v, nd=2):
            try:
                return f"{float(v):,.{nd}f}"
            except (TypeError, ValueError):
                return "—"
        print(f"\n{C.BOLD}  {'TIME':<17} {'SYMBOL':<14} {'DIR':<5} {'AMOUNT':>9} "
              f"{'ENTRY':>10} {'EXIT':>10} {'RESULT':>12}{C.RESET}")
        print("  " + "─" * 84)
        wins = losses = 0
        total_profit = 0.0
        for t in sorted(rows, key=lambda x: x.get("time") or 0):
            tm = ts_to_str(t["time"])[:16] if t.get("time") else "—"
            d = str(t.get("direction") or "?")
            d = {"call": "UP", "up": "UP", "buy": "UP", "higher": "UP", "rise": "UP",
                 "1": "UP"}.get(d.lower(), {"put": "DOWN", "down": "DOWN", "sell": "DOWN",
                                             "lower": "DOWN", "fall": "DOWN",
                                             "0": "DOWN"}.get(d.lower(), d))
            status = str(t.get("status") or "?").lower()
            profit = t.get("profit")
            if status in ("win", "won"):
                col, res = C.GREEN, "WIN"
                wins += 1
            elif status in ("loss", "lost", "lose"):
                col, res = C.RED, "LOSS"
                losses += 1
            elif status in ("open", "active", "pending", "running"):
                col, res = C.YELLOW, "OPEN"
            else:
                col, res = C.DIM, status.upper()
            if isinstance(profit, (int, float)):
                total_profit += profit
                res += f" {profit:+.2f}$"
            print(f"  {tm:<17} {str(t.get('symbol', '?')):<14} {d:<5} "
                  f"{fnum(t.get('amount')):>9} {fnum(t.get('entry'), 5):>10} "
                  f"{fnum(t.get('exit'), 5):>10} {col}{res:>12}{C.RESET}")
        print("  " + "─" * 84)
        n = len(rows)
        print(f"{C.DIM}  Total: {n} trades | Wins: {wins} | Losses: {losses}"
              + (f" | Net P/L: {'+' if total_profit >= 0 else ''}{total_profit:,.2f}$"
                 if any(isinstance(t.get('profit'), (int, float)) for t in rows) else "")
              + f"{C.RESET}")
        if n and confirm("Show the raw reply of a specific trade?", default_yes=False):
            i = input("Trade row number [1-N]: ").strip()
            if i.isdigit() and 1 <= int(i) <= n:
                print(json.dumps(rows[int(i) - 1], ensure_ascii=False, indent=1)[:1500])

    def _create_pending(self):
        print(f"\n{C.CYAN}— Create a pending order (executes automatically at a price/time) —{C.RESET}")
        sym = choose_from_list("Asset:", self.asset_symbols)
        if not sym:
            return
        direction = input("Direction  [b]=buy  [s]=sell: ").strip().lower()
        is_buy = direction in ("b", "buy")
        try:
            amount = float(input_default("Amount in USD", "10"))
            duration = self._parse_duration(input_default("Duration after activation", "60"))
            trigger = float(input("Trigger price (leave empty for time-based activation): ").strip() or "nan")
        except ValueError:
            print(f"{C.RED}Invalid input{C.RESET}")
            return
        when = input("Activation time (YYYY-MM-DD HH:MM — empty = immediately at price): ").strip()
        candidates = []
        base = {"symbol": sym, "direction": "buy" if is_buy else "sell", "amount": amount,
                "duration": duration, "account": "demo"}
        if trigger == trigger:  # not NaN
            candidates.append({"type": "createPendingTrade", "data": {**base, "triggerPrice": trigger}})
            candidates.append({"type": "pendingTrade", "data": {**base, "triggerPrice": trigger}})
            candidates.append({"type": "createPendingOrder", "data": {**base, "triggerPrice": trigger}})
        if when:
            try:
                ts = datetime.strptime(when, "%Y-%m-%d %H:%M").timestamp() * 1000
            except ValueError:
                ts = None
            if ts:
                candidates.append({"type": "createPendingTrade",
                                   "data": {**base, "triggerAt": ts}})
        candidates.append({"type": "createPendingTrade", "data": base})  # bare minimum
        for msg in candidates:
            resp, err = self.ws.request(msg, timeout=10)
            if resp is None and "Unknown message type" in (err or ""):
                continue
            if resp and resp.get("type") == "error" and "Unknown message type" in \
                    str(resp.get("data", {}).get("error", "")):
                continue
            print(f"{C.GREEN}✓ Command sent ({msg.get('type')}){C.RESET}")
            print(f"  Reply: {json.dumps(resp or err, ensure_ascii=False)[:300]}")
            return
        print(f"{C.RED}No pending-order format was accepted — share the log for tuning.{C.RESET}")

    def _cancel_pending(self):
        order_id = input("Pending order ID (from the order list/log): ").strip()
        if not order_id:
            return
        for msg in ({"type": "cancelPendingTrade", "data": {"orderId": order_id}},
                    {"type": "cancelTrade", "data": {"tradeId": order_id}},
                    {"type": "cancelPendingOrder", "data": {"orderId": order_id}}):
            resp, err = self.ws.request(msg, timeout=10)
            if resp is None and "Unknown message type" in (err or ""):
                continue
            if resp and resp.get("type") == "error" and "Unknown message type" in \
                    str(resp.get("data", {}).get("error", "")):
                continue
            print(f"Reply: {json.dumps(resp or err, ensure_ascii=False)[:300]}")
            return
        print(f"{C.RED}No format was accepted.{C.RESET}")

    def _request_list(self, title: str, msgs: list[dict], profile_key: str):
        known = self.probe.profile.get(profile_key)
        order = [known] if isinstance(known, int) and 0 <= known < len(msgs) \
            else range(len(msgs))
        for idx in order:
            msg = msgs[idx]
            resp, err = self.ws.request(msg, timeout=10)
            if resp is None and "Unknown message type" in (err or ""):
                continue
            if resp and resp.get("type") == "error" and "Unknown message type" in \
                    str(resp.get("data", {}).get("error", "")):
                continue
            self.probe.profile[profile_key] = idx
            self.probe.save_profile()
            print(f"\n{C.BOLD}— {title} —{C.RESET}")
            print(json.dumps(resp or {"error": err}, ensure_ascii=False, indent=1)[:3000])
            return
        print(f"{C.YELLOW}No format was accepted — try the log (option 4).{C.RESET}")

    def _show_trades_from_log(self):
        """Show the recent messages containing trade keywords from the log file."""
        if not os.path.exists(TRAFFIC_LOG):
            print(f"{C.DIM}No log yet.{C.RESET}")
            return
        hits = []
        with open(TRAFFIC_LOG, encoding="utf-8") as f:
            for line in f:
                if re.search(r"trade|order|position|deal", line, re.I):
                    hits.append(line.strip())
        if not hits:
            print(f"{C.DIM}No trade messages in the log yet.{C.RESET}")
            return
        for line in hits[-15:]:
            print("  " + line[:240])

    # ─────────── 6) balance & demo settings ───────────
    def cmd_balance(self):
        bal = self.auth.balance()
        if bal:
            self._print_balance(bal)
        else:
            print(f"{C.YELLOW}Could not fetch the balance via REST.{C.RESET}")
        print(f"""
{C.BOLD}Demo account options:{C.RESET}
 {C.BOLD}1){C.RESET} Set the demo balance (e.g. 10000)
 {C.BOLD}2){C.RESET} Reset the demo account back to 10,000$
 {C.BOLD}0){C.RESET} Back""")
        c = input("> ").strip()
        if c == "1":
            try:
                amount = float(input("New demo balance: "))
                data = self.auth.demo_set(amount)
                print(f"Reply: {json.dumps(data, ensure_ascii=False)[:200]}")
            except ValueError:
                print(f"{C.RED}Invalid number{C.RESET}")
        elif c == "2":
            data = self.auth.demo_reset()
            print(f"Reply: {json.dumps(data, ensure_ascii=False)[:200]}")

    # ─────────── 7) channel status ───────────
    def cmd_channel(self):
        if not self.ws:
            print("No channel.")
            return
        print(f"""
{C.BOLD}— Channel status —{C.RESET}
 Connected: {'yes' if self.ws.connected.is_set() else 'no'}
 Authenticated: {'yes' if self.ws.authenticated.is_set() else 'no'}
 Messages received: {self.ws.messages_in}
 Last pong: {'—' if not self.ws.last_pong else f'{time.time() - self.ws.last_pong:.0f}s ago'}
 Server clock offset: {self.ws.server_offset_ms:+.0f}ms
 Subscribed topics: {self.ws._subscribed_topics}
 Discovered formats: {json.dumps(self.probe.profile, ensure_ascii=False)}
 Traffic log: {TRAFFIC_LOG}""")
        if confirm("Show the last 10 messages from the log?", default_yes=True):
            if os.path.exists(TRAFFIC_LOG):
                with open(TRAFFIC_LOG, encoding="utf-8") as f:
                    lines = f.readlines()
                for line in lines[-10:]:
                    print("  " + line.strip()[:260])
            else:
                print(f"{C.DIM}The log is empty.{C.RESET}")

    def cmd_relogin(self):
        """Log in again after a session expiry — closes the channel and repeats the
        full flow."""
        print(f"\n{C.CYAN}— Log in again —{C.RESET}")
        if self.ws:
            self.ws.close()
        time.sleep(0.5)
        if self.do_login():
            print(f"{C.GREEN}✓ New session authenticated — continue working.{C.RESET}")
        else:
            self._status_line = "re-login failed — try L again"

    def cmd_exit(self):
        self._running = False
        print(f"{C.DIM}Closing the channel…{C.RESET}")
        if self.ws:
            self.ws.close()
        print(f"{C.CYAN}Goodbye 👋{C.RESET}")


# ════════════════════════ entry point ════════════════════════
def main() -> int:
    signal.signal(signal.SIGINT, signal.default_int_handler)
    app = TradoWixApp()
    app.banner()
    try:
        if not app.do_login():
            print(f"\n{C.RED}Login failed — try again with a valid account.{C.RESET}")
            print(f"{C.DIM}Reminder: first-time registration requires a real browser (Cloudflare"
                  f" challenge), then use your email and password here.{C.RESET}")
            return 1
        app.main_menu()
    except (KeyboardInterrupt, EOFError):
        print(f"\n{C.YELLOW}Early exit.{C.RESET}")
        if app.ws:
            app.ws.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
