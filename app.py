#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
╔══════════════════════════════════════════════════════════════════════╗
║  TradoWix Terminal — عميل تداول احترافي لمنصة TradoWix في الطرفية     ║
║  TradoWix unofficial terminal client (reverse-engineered)          ║
╠══════════════════════════════════════════════════════════════════════╣
║  البروتوكول مطابق حرفياً لسلوك المنصة (مفكك من كود المنصة نفسها):    ║
║   • REST  : POST /api/auth/login {email,password,twoFactorCode}     ║
║             ← {success, sessionToken, user, ...} + كوكي جلسة       ║
║   • WS    : wss://api.tradowix.com/ws                               ║
║             ← authRequired → {"type":"authenticate","token":...}    ║
║             → authenticated → subscribe(topics) → بث الأسعار      ║
║   • طلبات WS تحمل requestId بصيغة req-<وقت>-<عشوائي> (مثل المتصفح)  ║
╚══════════════════════════════════════════════════════════════════════╝

التشغيل:
    pip install requests websocket-client
    python app.py

ملاحظة مهمة: طبقة "الاكتشاف الذاتي" (ProtocolProbe) تجرّب صيغ الرسائل
المرشحة للعمليات غير الموثقة (الشموع/الأصول/الصفقات) بالترتيب، تعتمد
الصيغة التي يقبله السيرفر، وتسجل كل الرسائل في tradowix_traffic.jsonl
حتى يمكن ضبط أي صيغة فوراً بعد أول جلسة حقيقية.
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
    print("المكتبة requests غير مثبتة — نفّذ:  pip install requests")
    sys.exit(1)

try:
    import websocket  # websocket-client
except ImportError:
    print("المكتبة websocket-client غير مثبتة — نفّذ:  pip install websocket-client")
    sys.exit(1)

APP_NAME = "TradoWix Terminal"
APP_VERSION = "1.0.0"

# ════════════════════════ ثوابت المنصة (مستخرجة من الكود الرسمي) ════════════════════════
BASE_URL = "https://tradowix.com"
API_BASE = "https://tradowix.com"          # REST يعمل على النطاق الرئيسي مع كوكي الجلسة
WS_URL = "wss://api.tradowix.com/ws"        # سيرفر البيانات الحية (مصادقة إلزامية)
ADMIN_WS_URL = "wss://api.tradowix.com/ws/admin"  # القناة الإدارية (لا نستخدمها)

EP_LOGIN = "/api/auth/login"
EP_ME = "/api/auth/me"
EP_BALANCE = "/api/user/balance"
EP_DEMO_SET = "/api/user/demo/set"
EP_DEMO_RESET = "/api/user/demo/reset"

# الإطارات الزمنية المدعومة (دقائق لكل شمعة)
TIMEFRAMES: dict[str, int] = {
    "S5": 5 / 60, "S15": 15 / 60, "S30": 30 / 60,
    "M1": 1, "M2": 2, "M5": 5, "M15": 15, "M30": 30,
    "H1": 60, "H4": 240, "D1": 1440,
}

# مدد انتهاء الصفقات الشائعة في منصات الخيارات الثنائية (ثوانٍ)
DURATIONS: list[int] = [30, 60, 120, 300, 600, 900, 1800, 3600, 14400, 86400]

TRAFFIC_LOG = os.path.join(os.path.dirname(os.path.abspath(__file__)), "tradowix_traffic.jsonl")
PROFILE_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".tradowix_profile.json")

# أصول شائعة (من الكود المفكك — للعرض الافتراضي عند تعذر الجلب الحي)
FALLBACK_ASSETS = [
    "EURUSD-OTC", "GBPUSD-OTC", "AUDUSD-OTC", "NZDUSD-OTC", "USDCAD-OTC", "USDCHF-OTC",
    "EURGBP-OTC", "EURAUD-OTC", "GBPAUD-OTC", "AUDNZD-OTC", "AUDCAD-OTC", "NZDCAD-OTC",
    "USDSGD-OTC", "USDMXN-OTC", "USDTRY-OTC", "USDZAR-OTC",
    "EURUSD", "GBPUSD", "USDJPY", "AUDUSD", "USDCAD", "USDCHF", "NZDUSD",
    "BTCUSD", "ETHUSD", "BNBUSD", "SOLUSD", "LTCUSD", "XRPUSD", "ADAUSD", "DOGEUSD",
]


# ════════════════════════ ألوان الطرفية ════════════════════════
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
    """حوّل طابع زمني (ثوانٍ أو ميلي ثانية) إلى نص."""
    if ts is None:
        return "?"
    if ts > 1e12:          # ميلي ثانية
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
    """عرض قائمة للاختيار (يفضل الطباعة الحرفية ثم الإدخال الحر)."""
    print(f"\n{C.CYAN}{title}{C.RESET}")
    print(f"{C.DIM}اكتب الرقم أو الاسم مباشرة (مثال: EURUSD-OTC أو M5) — فراغ للإلغاء{C.RESET}")
    raw = input("> ").strip()
    if not raw:
        return None
    if raw.isdigit():
        idx = int(raw) - start
        if 0 <= idx < len(options):
            return options[idx]
        print(f"{C.RED}رقم خارج النطاق{C.RESET}")
        return None
    # مطابقة حرة (غير حساسة لحالة الأحرف)
    rl = raw.lower()
    for o in options:
        if o.lower() == rl:
            return o
    for o in options:  # مطابقة جزئية
        if rl in o.lower():
            return o
    return raw  # نمرر القيمة كما هي — السيرفر هو الحكم


def confirm(prompt: str, default_yes: bool = False) -> bool:
    tip = "Y/n" if default_yes else "y/N"
    val = input(f"{prompt} {C.DIM}[{tip}]{C.RESET}: ").strip().lower()
    if not val:
        return default_yes
    return val in ("y", "yes", "نعم", "ن", "ا")


# ════════════════════════ مسجل الحركة الكاملة ════════════════════════
class TrafficRecorder:
    """يسجّل كل رسالة WS (كما تفعل أدوات المطوّر في المتصفح) في JSONL."""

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


# ════════════════════════ عميل REST (المصادقة والرصيد) ════════════════════════
class TradoWixAuth:
    """تسجيل الدخول عبر REST والحصول على جلسة (توكن WS + كوكي للطلبات).

    الحزمة في المتصفح: apiClient.post("/api/auth/login", {email, password, twoFactorCode})
    الرد: {success, sessionToken, user, requiresEmailVerification, requiresTwoFactor, oauthOnly}
    كل طلبات REST اللاحقة تستخدم كوكي الجلسة (credentials: include).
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

    # ── الدخول ──
    def login(self, email: str, password: str, two_factor: Optional[str] = None,
              interactive_2fa: Optional[Callable[[], str]] = None) -> bool:
        """يسجّل الدخول. يعيد True عند نجاح الجلسة. يدعم إدخال رمز 2FA عند الطلب."""
        self.email, self.password = email, password
        for attempt in range(2):  # محاولتان: الأولى قد تطلب 2FA
            body = {"email": email, "password": password}
            if two_factor:
                body["twoFactorCode"] = two_factor
            ok, data = self._post_json(EP_LOGIN, body)
            self.recorder.log("http", {"endpoint": EP_LOGIN, "response": data})
            if not ok:
                return False
            if not data.get("success"):
                # حالات معروفة من الرد الفعلي للمنصة
                if data.get("requiresTwoFactor"):
                    if interactive_2fa is None or attempt == 1:
                        print(f"{C.RED}الحساب محمي بتحقق خطوتين (2FA) ولا يمكن إكماله هنا.{C.RESET}")
                        return False
                    two_factor = interactive_2fa()
                    if not two_factor:
                        return False
                    continue
                if data.get("requiresEmailVerification"):
                    print(f"{C.RED}البريد غير موثّق. افتح المتصفح وفعّل الحساب من رسالة التفعيل ثم أعد المحاولة.{C.RESET}")
                    if confirm("إرسال رسالة تفعيل جديدة الآن؟"):
                        self._post_json("/api/auth/resend-verification", {"email": email})
                    return False
                if data.get("oauthOnly"):
                    print(f"{C.RED}هذا الحساب مرتبط بدخول Google فقط — لا يمكن الدخول بكلمة سر.{C.RESET}")
                    return False
                print(f"{C.RED}فشل الدخول: {data.get('message', 'سبب غير معروف')}{C.RESET}")
                return False
            # نجاح
            self.session_token = data.get("sessionToken")
            self.user = data.get("user") or {}
            print(f"{C.GREEN}✓ تم تسجيل الدخول: {self.user.get('displayName') or email}{C.RESET}")
            if self.user:
                created = self.user.get("createdAt")
                if created:
                    print(f"{C.DIM}  الحساب منشأ في: {created}{C.RESET}")
            return bool(self.session_token)
        return False

    # ── الطلبات ──
    def _post_json(self, path: str, body: Any) -> tuple[bool, dict]:
        try:
            r = self.http.post(API_BASE + path, json=body, timeout=20)
            try:
                data = r.json()
            except ValueError:
                data = {"success": False, "message": f"رد غير JSON ({r.status_code})"}
            if r.status_code >= 500:
                return False, {"success": False, "message": f"خطأ سيرفر {r.status_code}"}
            return True, data
        except requests.RequestException as e:
            return False, {"success": False, "message": f"خطأ شبكة: {e}"}

    def _get_json(self, path: str) -> tuple[bool, dict]:
        try:
            r = self.http.get(API_BASE + path, timeout=20)
            try:
                data = r.json()
            except ValueError:
                data = {"success": False, "message": f"رد غير JSON ({r.status_code})"}
            return (r.status_code < 400), data
        except requests.RequestException as e:
            return False, {"success": False, "message": f"خطأ شبكة: {e}"}

    # ── واجهات معروفة ──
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


# ════════════════════════ عميل WebSocket ════════════════════════
@dataclass
class PendingRequest:
    future: threading.Event = field(default_factory=threading.Event)
    response: Optional[dict] = None
    error: Optional[str] = None


class TradoWixWS:
    """عميل wss://api.tradowix.com/ws — مطابق حرفياً لخط أنابيب onmessage المفكك:

    1) الاتصال → السيرفر يرسل {"type":"authRequired",...}
    2) نرسل   {"type":"authenticate","token":<sessionToken>} (نفس الرسالة بالضبط)
    3) السيرفر → {"type":"authenticated",...}  ← رسالة النجاح (ليست "ready"!)
       ثم نعيد إرسال الاشتراكات وندفع طابور الرسائل (resubscribeHandlers + flushMessageQueue)
    4) خطأ قبل المصادقة → إعادة محاولة authenticate حتى 3 مرات كل 2s ثم reconnect
       (نفس authErrorRetryCount في المتصفح)
    5) "Invalid or expired session" → انتهاء الجلسة: قطع بلا إعادة اتصال + expireSession
       (نفس سلوك المتصفح حرفياً)
    6) ping دوري (pong بلا requestId = نبض) + timeSync لفرق ساعة السيرفر
    7) إعادة اتصال بتراجع أُسّي مع jitter (scheduleReconnect)
    ملاحظة: المتصفح يرسل أيضاً {"type":"sessionSync","state":<سياق مختوم>} كل 60s
    بعد النجاح — السياق مختوم ببصمة جهاز (module 591610) لا يمكن تزويره من بايثون،
    وهو يُرسل بعد authenticated لذا لا يعيق المصادقة؛ أوقفناه لتجنب إرسال حالة ملفقة.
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
        self.user_agent = user_agent   # نفس UA لكل من REST و WS — الجلسة مربوطة به
        self.cookie_header = cookie_header  # كوكيز الجلسة تُرسل في مصافحة WS كالمتصفح
        self.ws: Optional[websocket.WebSocketApp] = None
        self.connected = threading.Event()
        self.authenticated = threading.Event()
        self.closed_by_user = False
        self.session_expired = False

        self._subscribed_topics: list[str] = []       # نفس سلوك subscribedTopics في المتصفح
        self._handlers: dict[str, list[Callable[[dict], None]]] = {}
        self._pending: dict[str, PendingRequest] = {}
        self._pending_lock = threading.Lock()
        self._req_counter = 0
        self._send_lock = threading.Lock()
        self._ping_thread: Optional[threading.Thread] = None
        self._recv_thread: Optional[threading.Thread] = None
        self._auth_error_retries = 0                  # مثل authErrorRetryCount (حد 3)
        self._message_queue: list[dict] = []           # مثل messageQueue (حد 200)

        # قياسات مفيدة
        self.server_offset_ms = 0.0    # فرق ساعة السيرفر عن ساعتنا
        self.last_pong = 0.0
        self.messages_in = 0

    # ── التشغيل ──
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
                # نفس سلوك المتصفح: انتهاء الجلسة لا يعاد بعده الاتصال تلقائياً
                self._status("انتهت الجلسة — أعد تسجيل الدخول (خيار L من القائمة)")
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
                self._status(f"disconnected — إعادة اتصال بعد {backoff:.0f}s")
            except Exception as e:  # noqa: BLE001
                self._status(f"خطأ اتصال: {e}")
            time.sleep(backoff)
            backoff = min(backoff * 1.7, 30.0)

    def close(self):
        self.closed_by_user = True
        try:
            if self.ws:
                self.ws.close()
        except Exception:
            pass

    # ── أحداث ──
    def _status(self, s: str):
        if self.on_status_cb:
            try:
                self.on_status_cb(s)
            except Exception:
                pass

    def _on_open(self, _ws):
        self.connected.set()
        self._status("متصل — بانتظار المصادقة")
        # المتصفح يبدأ نبضاً — نبدأ خيط ping خاصاً بنا
        if not self._ping_thread or not self._ping_thread.is_alive():
            self._ping_thread = threading.Thread(target=self._ping_loop, daemon=True)
            self._ping_thread.start()

    def _on_error(self, _ws, err):
        self._status(f"خطأ: {err}")

    def _on_close(self, _ws, code, reason):
        self.connected.clear()
        self.authenticated.clear()
        self._fail_all_pending(f"أُغلق الاتصال (code={code})")
        self._status(f"انقطع الاتصال {code} {reason or ''}")

    # ── الاستلام والتوجيه ──
    def _on_message(self, _ws, raw: str):
        self.messages_in += 1
        try:
            msg = json.loads(raw)
        except ValueError:
            self.recorder.log("in", {"raw": raw[:400], "parse": "غير JSON"})
            return
        self.recorder.log("in", msg)
        mtype = msg.get("type", "")

        # معالجة الحالات المعروفة من الكود المفكك
        if mtype == "pong":
            self.last_pong = time.time()
            return
        if mtype == "authRequired":
            self._send_immediate({"type": "authenticate", "token": self.token})
            return
        # مزامنة الساعة: حدّث الفرق إن وُجد timestamp ثم أكمل المعالجة (لا تبتلع الرسالة)
        ts = msg.get("timestamp")
        if isinstance(ts, (int, float)):
            self.server_offset_ms = ts - time.time() * 1000
        if mtype == "timeSync":
            return
        # ✦ رسالة نجاح المصادقة الفعلية هي "authenticated" (من الكود المفكك:
        #   "authenticated"===i.type → _isAuthenticated=true + resubscribe + flush)
        #   نُبقي "ready" كمرادف احتياطي.
        if mtype in ("authenticated", "ready"):
            if not self.authenticated.is_set():
                self.authenticated.set()
                self._status("مصادَق ✓ (authenticated)")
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
            # من الكود المفكك: invalid/expired session ⇒ expireSession + قطع نهائي
            low = err_text.lower()
            if ("invalid or expired session" in low or "session not found" in low
                    or "session expired" in low):
                self._expire_session()
                return
            # خطأ قبل اكتمال المصادقة ⇒ أعد authenticate (حتى 3 مرات كل 2s ثم reconnect)
            if not self.authenticated.is_set() and not self.session_expired:
                if self._auth_error_retries < 3:
                    self._auth_error_retries += 1
                    self._status(f"خطأ مصادقة ({self._auth_error_retries}/3) — "
                                 f"إعادة المحاولة بعد 2s: {err_text}")
                    threading.Timer(2.0, self._reauthenticate).start()
                return
            # خطأ غير مرتبط بطلب — اعرضه ولا تكرره
            self._status(f"خطأ من السيرفر: {data.get('error', data)}")
            self._emit("error", msg)
            return

        # رد على طلب يحمل requestId؟ (tradeFailed = رفض صفقة = فشل الطلب)
        rid = msg.get("requestId")
        if rid:
            with self._pending_lock:
                pr = self._pending.pop(rid, None)
            if pr:
                if mtype == "tradeFailed":
                    data = msg.get("data") or {}
                    pr.error = str(data.get("Error") or data.get("error") or
                                   "فشل تنفيذ الصفقة")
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

    # ── الإرسال ──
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
        """طابور قبل المصادقة وإرسال فوري بعدها — مثل messageQueue/flushMessageQueue."""
        if not self.authenticated.is_set():
            if len(self._message_queue) >= 200:
                self._message_queue.pop(0)     # حد المتصفح نفسه
            self._message_queue.append(msg)
            return True                        # صُفّ — سيُرسل بعد المصادقة
        return self._send_immediate(msg)

    def _flush_message_queue(self):
        queued, self._message_queue = self._message_queue, []
        for m in queued:
            self._send_immediate(m)

    def _reauthenticate(self):
        """إعادة إرسال authenticate (نفس نمط authErrorRetryTimer في المتصفح)."""
        if self.session_expired or self.closed_by_user:
            return
        if self.ws and self.connected.is_set() and not self.authenticated.is_set():
            self._send_immediate({"type": "authenticate", "token": self.token})

    def _expire_session(self):
        """انتهت الجلسة: قطع نهائي بلا إعادة اتصال (نفس سلوك onmessage المفكك)."""
        self.session_expired = True
        self.authenticated.clear()
        self._fail_all_pending("انتهت الجلسة (Invalid or expired session)")
        self._status("انتهت صلاحية الجلسة — أعد تسجيل الدخول")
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
        """نفس استدعاء المتصفح: sendMessage({type:"subscribe", topics:[...]})"""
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
        while not self.closed_by_user:
            time.sleep(20)
            if self.connected.is_set() and not self.closed_by_user:
                self._send_immediate({"type": "ping"})

    # ── الطلبات بمُعرّف (نمط sendRequest في المتصفح) ──
    def request(self, msg: dict, timeout: float = 10.0) -> tuple[Optional[dict], Optional[str]]:
        """أرسل رسالة طلب مع requestId فريد وانتظر الرد (أو الخطأ).

        نفس نمط المتصفح: req-<وقت>-<عشوائي>، مهلة 10 ثوانٍ، حد 100 طلب معلّق.
        الرفض عند نوع "error" أو "tradeFailed" (نفس شرط onmessage المفكك).
        """
        with self._pending_lock:
            if len(self._pending) >= 100:
                return None, "تجاوز حد الطلبات المعلّقة (100)"
            self._req_counter += 1
            rid = f"req-{int(time.time() * 1000)}-{random.randint(1000, 9999)}"
            msg = dict(msg)
            msg["requestId"] = rid
            pr = PendingRequest()
            self._pending[rid] = pr
        ok = self._send_immediate(msg)
        if not ok and not self.authenticated.is_set():
            # صُفّ الرسالة (مع requestId) — تُرسل فور المصادقة ويرد عليها السيرفر
            if len(self._message_queue) >= 200:
                self._message_queue.pop(0)
            self._message_queue.append(msg)
        elif not ok:
            with self._pending_lock:
                self._pending.pop(rid, None)
            return None, "الإرسال فشل — لا يوجد اتصال"
        if not pr.future.wait(timeout):
            with self._pending_lock:
                self._pending.pop(rid, None)
            # رد دفع بلا requestId؟ البحث في الوارد موجود في ProtocolProbe
            return None, f"انتهت المهلة ({timeout:.0f}s) بلا رد"
        return pr.response, pr.error

    def _fail_all_pending(self, reason: str):
        with self._pending_lock:
            items = list(self._pending.items())
            self._pending.clear()
        for _rid, pr in items:
            pr.error = reason
            pr.future.set()


# ════════════════════════ طبقة اكتشاف صيغ التداول ════════════════════════
class CandleData:
    """شمعة موحّدة بغض النظر عن صيغة السيرفر."""
    def __init__(self, ts, o, h, l, c, v=None):
        self.ts = float(ts)          # ميلي ثانية أو ثوانٍ — يُوحّد عند الإنشاء
        if self.ts > 1e12:
            self.ts /= 1000.0
        self.o, self.h, self.l, self.c = float(o), float(h), float(l), float(c)
        self.v = float(v) if v is not None else 0.0

    def __repr__(self):
        return f"{ts_to_str(self.ts)} O:{self.o:g} H:{self.h:g} L:{self.l:g} C:{self.c:g}"


def extract_candles(payload: Any) -> list[CandleData]:
    """ابحث في أي بنية JSON عن مصفوفة شموع (تتعرف على الأشكال الشائعة).

    تعمل على: [[ts,o,h,l,c,v],...] أو [{t/time/timestamp,o/open,h/high,l/low,c/close},...]
    """
    def is_num(x):
        return isinstance(x, (int, float)) and not isinstance(x, bool)

    def looks_like_row(row) -> bool:
        if isinstance(row, (list, tuple)):
            nums = [x for x in row if is_num(x)]
            if len(nums) >= 4 and len(row) <= 8:
                # غالباً ts أولاً أو آخراً؛ قيم OHLC قريبة نسبياً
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
                if len(nums) == 4:  # o,h,l,c بدون زمن (نادر)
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
    rows = max(buckets, key=len)  # أكبر مصفوفة شموع مرشحة
    out = []
    for r in rows:
        cd = from_row(r)
        if cd:
            out.append(cd)
    out.sort(key=lambda c: c.ts)
    return out


def extract_assets(payload: Any) -> list[dict]:
    """استخرج قائمة أصول من أي بنية — يبحث عن كائنات فيها رمز + عائد + حالة."""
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
    """يجرّب صيغ الرسائل المرشحة بالترتيب حتى يقبل السيرفر واحدة.

    صيغ "المرشحين" مبنية على: أنماط الكود المفكك (كل الطلبات تحمل type و requestId)،
    وسلوك عائلة المنصات نفسها (Pocket Option/Quotex). أول صيغة يرد عليها السيرفر
    برسالة ليست "Unknown message type" تُعتمد وتُحفظ في ملف التعريف.
    """

    # ── الشموع ──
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

    # ── الأصول ──
    ASSET_MSGS: list[dict] = [
        {"type": "getAssets"},
        {"type": "assets"},
        {"type": "getSymbols"},
        {"type": "symbols"},
        {"type": "getInstruments"},
        {"type": "getMarkets"},
        {"type": "getAssets", "data": {}},
    ]

    # ── مواضيع الاشتراك المحتملة للسعر اللحظي ──
    PRICE_TOPICS: list[Callable] = [
        lambda sym: [f"quotes:{sym}"],
        lambda sym: [f"asset:{sym}"],
        lambda sym: [f"price:{sym}"],
        lambda sym: [f"ticker:{sym}"],
        lambda sym: [f"symbol:{sym}"],
        lambda sym: [f"candles:{sym}"],
        lambda sym: ["quotes"],          # بث عام لكل الأسعار
        lambda sym: [f"quotes.{sym}"],
    ]

    def __init__(self, ws: TradoWixWS, profile_path: str = PROFILE_PATH):
        self.ws = ws
        self.profile_path = profile_path
        self.profile: dict[str, Any] = self._load_profile()
        self._price_topic_hit: dict[str, bool] = {}
        self._last_price_msg: dict[str, Any] = {}
        # آخر الرسائل الخام (لالتقاط ردود السيرفر التي لا تعيد requestId)
        self.recent: list[dict] = []
        self.ws.on("*", self._note_raw)

    def _note_raw(self, msg: dict):
        self.recent.append(msg)
        if len(self.recent) > 30:
            del self.recent[:15]

    def _extract_around(self, extractor: Callable[[Any], list]) -> list:
        """جرّب المستخرج على آخر الرسائل الخام (للردود بدون requestId)."""
        for m in reversed(self.recent):
            try:
                got = extractor(m)
            except Exception:
                got = []
            if got:
                return got
        return []

    # ── حفظ/تحميل ما اكتُشف ──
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

    # ── الشموع ──
    def fetch_candles(self, symbol: str, timeframe: str, count: int,
                      end_ms: Optional[float] = None) -> tuple[list[CandleData], Optional[str]]:
        """اجلب شموعاً حتى لحظة end_ms (ميلي ثانية). يعيد (الشموع، ملاحظة)."""
        end = end_ms if end_ms is not None else time.time() * 1000
        # إن كنا نعرف الصيغة الفائزة مسبقاً استخدمها فوراً
        known = self.profile.get("candle_msg_index")
        order = ([known] if isinstance(known, int) and 0 <= known < len(self.CANDLE_MSGS)
                 else None)
        indices = order if order else list(range(len(self.CANDLE_MSGS)))
        for idx in indices:
            mk = self.CANDLE_MSGS[idx]
            msg = mk(symbol, timeframe, count, end)
            self.recent.clear()                      # نلتقط فقط الردود التالية للطلب
            resp, err = self.ws.request(msg, timeout=10)
            note = f"الصيغة #{idx + 1} ({msg.get('type')})"
            if resp is None:
                if "Unknown message type" in (err or ""):
                    continue  # الصيغة غير موجودة — جرّب التالية
                # ربما ردّ السيرفر برسالة دفع بلا requestId — ابحث في الوارد حديثاً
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
                return [], (f"{note}: قبل السيرفر لكن لم نتعرف على شموع في الرد "
                            f"(الشكل: {_shape(resp)}). راجع tradowix_traffic.jsonl")
            return candles, None
        return [], "استنفدت كل الصيغ المرشحة — راجع سجل الحركة وأرسله للمطابقة"

    # ── الأصول ──
    def fetch_assets(self) -> tuple[list[dict], Optional[str]]:
        known = self.profile.get("asset_msg_index")
        indices = [known] if isinstance(known, int) and 0 <= known < len(self.ASSET_MSGS) \
            else list(range(len(self.ASSET_MSGS)))
        for idx in indices:
            msg = dict(self.ASSET_MSGS[idx])
            resp, err = self.ws.request(msg, timeout=10)
            note = f"الصيغة #{idx + 1} ({msg.get('type')})"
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
                return [], (f"{note}: قبِل السيرفر الطلب لكن لم نجد أصولاً في الرد "
                            f"(الشكل: {_shape(resp)})")
            return assets, None
        return [], "استنفدت صيغ طلب الأصول"

    # ── السعر اللحظي: اشتراك + التقاط ──
    def watch_price(self, symbol: str, on_update: Callable[[dict], None]) -> list[str]:
        """اشترك في مواضيع السعر المرشحة، وسجّل آخر رسالة وصلت لكل موضوع."""
        known: Optional[list[str]] = self.profile.get("price_topic", {}).get(symbol)
        if known:
            self.ws.subscribe(known)
            self.ws.on("*", on_update)
            return known
        # أثناء التجربة نسجّل كل وارد — حتى رسالة واحدة تكشف الموضوع الفعّال
        self.ws.on("*", lambda m: self.note_price_message(symbol, m))
        topics: list[str] = []
        for mk in self.PRICE_TOPICS:
            topics = mk(symbol)
            self.ws.subscribe(topics)
            time.sleep(1.2)          # مهلة قصيرة لعل السيرفر يدفع بيانات
            if self._price_topic_hit.get(symbol):
                self.profile.setdefault("price_topic", {})[symbol] = topics
                self.save_profile()
                self.ws.on("*", on_update)
                return topics
        self.ws.on("*", on_update)
        return topics

    def note_price_message(self, symbol: str, msg: dict):
        """يسمّي الرسائل التي تحمل سعراً فعلياً — تستدعى من معالج النجمة."""
        mtype = msg.get("type", "")
        if mtype in ("error", "pong", "timeSync", "authRequired"):
            return
        s = json.dumps(msg, ensure_ascii=False)
        if symbol.lower() not in s.lower():
            return
        # يكفي وجود قيمة رقمية موجبة تشبه سعراً في مفتاح سعري معروف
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
    """خلاصة مختصرة لشكل بنية JSON (بدون القيم) لتشخيص الردود."""
    if depth > 3:
        return "…"
    if isinstance(x, dict):
        return "{" + ",".join(f"{k}:{_shape(v, depth + 1)}" for k, v in list(x.items())[:12]) + "}"
    if isinstance(x, list):
        return f"[{len(x)}×{_shape(x[0], depth + 1) if x else ''}]"
    return type(x).__name__


# ════════════════════════ التطبيق التفاعلي ════════════════════════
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

    # ─────────── الترحيب وتسجيل الدخول ───────────
    def banner(self):
        print(f"""{C.BG_DARK}{C.CYAN}{C.BOLD}
  ████████╗██████╗ ██╗   ██╗ █████╗ ██████╗ ███████╗██╗    ██╗
  ╚══██╔══╝██╔══██╗██║   ██║██╔══██╗██╔══██╗██╔════╝██║    ██║
     ██║   ██████╔╝██║   ██║███████║██║  ██║█████╗  ██║ █╗ ██║
     ██║   ██╔══██╗╚██╗ ██╔╝██╔══██║██║  ██║██╔══╝  ██║███╗██║
     ██║   ██║  ██║ ╚████╔╝ ██║  ██║██████╔╝███████╗╚███╔███╔╝
     ╚═╝   ╚═╝  ╚═╝  ╚═══╝  ╚═╝  ╚═╝╚═════╝ ╚══════╝ ╚══╝╚══╝ {C.RESET}
  {C.BOLD}{APP_NAME} v{APP_VERSION} — عميل طرفية احترافي لمنصة TradoWix{C.RESET}
  {C.DIM}بروتوكول مطابق للمنصة: REST + wss://api.tradowix.com/ws{C.RESET}
  {C.DIM}كل الرسائل تُسجَّل في tradowix_traffic.jsonl للمراجعة{C.RESET}
""")

    def do_login(self) -> bool:
        print(f"{C.BOLD}— تسجيل الدخول إلى حسابك في TradoWix —{C.RESET}")
        print(f"{C.DIM}(كلمة السر مخفية أثناء الكتابة — الحساب التجريبي كافٍ){C.RESET}\n")
        email = input("البريد الإلكتروني: ").strip()
        if not email:
            return False
        password = getpass.getpass("كلمة السر     : ")
        if not password:
            return False

        def ask_2fa() -> str:
            print(f"{C.YELLOW}الحساب محمي بتحقق خطوتين — أدخل رمز المصادقة (من تطبيق Google Authenticator):{C.RESET}")
            return input("رمز 2FA: ").strip()

        ok = self.auth.login(email, password, interactive_2fa=ask_2fa)
        if not ok:
            return False

        # فحص الجلسة + الرصيد (REST بالكوكي — كما يفعل المتصفح تماماً)
        me = self.auth.me()
        bal = self.auth.balance()
        if bal:
            self._print_balance(bal)

        # فتح قناة البيانات الحية
        print(f"\n{C.DIM}… فتح قناة WebSocket: {WS_URL}{C.RESET}")
        # كوكيز الجلسة تُرسل أيضاً في مصافحة WS — كما يفعل المتصفح بالضبط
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
            # نفس UA لكل من REST و WS — الجلسة قد تكون مربوطة بالبصمة
            user_agent=self.auth.http.headers.get("User-Agent", "Mozilla/5.0"),
            cookie_header=cookie_header,
        )
        self.probe = ProtocolProbe(self.ws)
        self.ws.run_forever(threaded=True)

        # انتظار المصادقة (الترتيب الحرفي: authRequired → authenticate → authenticated)
        deadline = time.time() + 15
        while time.time() < deadline and not self.ws.authenticated.is_set():
            time.sleep(0.25)
        if not self.ws.authenticated.is_set():
            if self.ws.session_expired:
                print(f"{C.RED}✗ رفض السيرفر الجلسة (Invalid or expired session).{C.RESET}")
            else:
                print(f"{C.RED}⚠ لم تكتمل مصادقة قناة البيانات خلال 15 ثانية.{C.RESET}")
                print(f"{C.DIM}راجع السجل: {TRAFFIC_LOG} — وشاركه لضبط الصيغة فوراً.{C.RESET}")
            return False
        print(f"{C.GREEN}✓ قناة البيانات موثّقة ومتصلة (authenticated){C.RESET}")
        return True

    def _on_session_expired(self):
        """انتهت الجلسة أثناء العمل — نعرض تنبيهاً في القائمة (خيار L لإعادة الدخول)."""
        self._status_line = "انتهت الجلسة — اضغط L من القائمة الرئيسية لإعادة الدخول"

    def _on_ws_ready(self):
        # بعد ready نجلب الأصول فوراً (إن أمكن) لتجهيز قائمة العملات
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
        """اعرض الرصيد من أي بنية شائعة {demoBalance, balance} أو {demo:{},real:{}}."""
        def fmt(v):
            try:
                return f"{float(v):,.2f}"
            except (TypeError, ValueError):
                return str(v)
        demo = bal.get("demoBalance", bal.get("demo", {}).get("balance") if isinstance(bal.get("demo"), dict) else None)
        real = bal.get("balance", bal.get("real", {}).get("balance") if isinstance(bal.get("real"), dict) else None)
        cur = bal.get("currency") or bal.get("demoCurrency") or "$"
        print(f"{C.GREEN}رصيدك — تجريبي: {fmt(demo) if demo is not None else '؟'} {cur}"
              f"{C.RESET}{C.DIM} | حقيقي: {fmt(real) if real is not None else '؟'}{C.RESET}")

    # ─────────── القائمة الرئيسية ───────────
    def main_menu(self):
        while self._running:
            print(f"""
{C.BG_DARK}{C.BOLD}═════════════ القائمة الرئيسية ═════════════{C.RESET}
 {C.BOLD}1){C.RESET} الأسعار اللحظية  {C.BOLD}2){C.RESET} قائمة الأصول (العائد + الحالة)
 {C.BOLD}3){C.RESET} الشموع التاريخية (مع تمرير للخلف بدفعات)
 {C.BOLD}4){C.RESET} تنفيذ صفقة شراء/بيع {C.BOLD}(حساب تجريبي){C.RESET}
 {C.BOLD}5){C.RESET} الصفقات المفتوحة والمعلّقة (إنشاء/إلغاء أمر مؤجل)
 {C.BOLD}6){C.RESET} الرصيد + ضبط الحساب التجريبي
 {C.BOLD}7){C.RESET} حالة القناة + سجل آخر الرسائل
 {C.BOLD}L){C.RESET} إعادة تسجيل الدخول (عند انتهاء الجلسة)
 {C.BOLD}0){C.RESET} خروج
{C.DIM}الحالة: {self._status_line or '—'} | رسائل مستلمة: {self.ws.messages_in if self.ws else 0} | فرق ساعة السيرفر: {(self.ws.server_offset_ms if self.ws else 0):+.0f}ms{C.RESET}""")
            choice = input("اختر رقم الأمر > ").strip()
            actions = {
                "1": self.cmd_live_price,
                "2": self.cmd_assets,
                "3": self.cmd_candles,
                "4": self.cmd_trade,
                "5": self.cmd_trades_list,
                "6": self.cmd_balance,
                "7": self.cmd_channel,
                "l": self.cmd_relogin,
                "L": self.cmd_relogin,
                "0": self.cmd_exit,
            }
            fn = actions.get(choice)
            if fn:
                try:
                    fn()
                except KeyboardInterrupt:
                    print(f"\n{C.YELLOW}(إلغاء){C.RESET}")
                except Exception as e:  # noqa: BLE001
                    print(f"{C.RED}خطأ غير متوقع: {e}{C.RESET}")

    # ─────────── 1) الأسعار اللحظية ───────────
    def cmd_live_price(self):
        sym = choose_from_list("اختر الأصل للسعر اللحظي:", self.asset_symbols)
        if not sym:
            return
        print(f"\n{C.CYAN}— بث الأسعار الحية لـ {sym} —{C.RESET}")
        print(f"{C.DIM}توقف العرض بـ Ctrl+C. جارٍ تجربة مواضيع الاشتراك المرشحة…{C.RESET}")

        got_any = {"v": False}

        def on_msg(msg: dict):
            s = json.dumps(msg, ensure_ascii=False)
            if sym.lower() not in s.lower():
                return
            price = self._find_price(msg)
            if price is not None:
                got_any["v"] = True
                prev = self.live_prices.get(sym)
                self.live_prices[sym] = price
                arrow = " " if prev is None or prev == price else ("↑" if price > prev else "↓")
                print(f"  [{now_str()}] {sym} = {C.GREEN}{price:g}{C.RESET} {arrow}",
                      end="\r")

        topics = self.probe.watch_price(sym, on_msg)
        print(f"{C.DIM}مواضيع الاشتراك المرسلة: {topics}{C.RESET}")
        if got_any["v"]:
            print(f"{C.DIM}✓ وصلت بيانات حية — استمر حتى Ctrl+C (أقصى مدة 5 دقائق){C.RESET}")
        try:
            t0 = time.time()
            while time.time() - t0 < 300:
                time.sleep(0.5)
                # إن لم تصل بيانات بعد 20 ثانية: جرّب طلب سعر صريح كخطة بديلة
                if not got_any["v"] and time.time() - t0 > 20:
                    t0 = time.time()
                    self.ws.send({"type": "getQuote", "data": {"symbol": sym}})
                    self.ws.send({"type": "getPrice", "data": {"symbol": sym}})
        except KeyboardInterrupt:
            pass
        print(f"\n{C.DIM}(توقف البث){C.RESET}")

    def _find_price(self, msg: dict) -> Optional[float]:
        """استخرج قيمة سعرية من أي شكل رسالة شائع."""
        for k in ("price", "quote", "last", "lastPrice", "value", "rate", "currentPrice"):
            v = msg.get(k)
            if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                return float(v)
        data = msg.get("data")
        if isinstance(data, dict):
            for k in ("price", "quote", "last", "lastPrice", "value", "rate", "currentPrice"):
                v = data.get(k)
                if isinstance(v, (int, float)) and not isinstance(v, bool) and v > 0:
                    return float(v)
        return None

    # ─────────── 2) قائمة الأصول ───────────
    def cmd_assets(self):
        print(f"\n{C.CYAN}— قائمة الأصول: العائد٪ + الحالة —{C.RESET}")
        assets, err = self.probe.fetch_assets()
        if not assets:
            print(f"{C.YELLOW}تعذّر جلب القائمة الحية من السيرفر: {err}{C.RESET}")
            print(f"{C.DIM}تُعرض القائمة المرجعية من الكود المفكك (143 أداة، بدون عائد حي):{C.RESET}\n")
            for i, a in enumerate(FALLBACK_ASSETS, 1):
                print(f"  {i:3d}. {a}", end="  |" if i % 4 else "\n")
            print()
            return
        self.live_assets = assets
        rows = self._normalize_assets(assets)
        print(f"\n{C.BOLD}{'#':>4} {'الأصل':<16} {'العائد٪':>8} {'الحالة':>8}{C.RESET}")
        print("  " + "─" * 42)
        for i, r in enumerate(rows, 1):
            payout = r["payout"]
            state = r["state"]
            pc = C.GREEN if payout and payout >= 80 else (C.YELLOW if payout else C.DIM)
            sc = C.GREEN if state == "مفتوح" else (C.RED if state == "مغلق" else C.DIM)
            print(f"  {i:>4}. {r['symbol']:<16} {pc}{payout if payout else '—':>8}{C.RESET}"
                  f" {sc}{state:>8}{C.RESET}")
        print(f"\n{C.DIM}إجمالي: {len(rows)} أداة{C.RESET}")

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
                if payout <= 1:      # 0.92 شكل نسبي
                    payout *= 100
                payout = round(payout, 1)
            state_raw = pick(a, ["status", "state", "isOpen", "open", "active", "tradable",
                                 "enabled", "available"], None)
            if isinstance(state_raw, bool):
                state = "مفتوح" if state_raw else "مغلق"
            elif isinstance(state_raw, str):
                state = "مفتوح" if state_raw.lower() in ("open", "active", "available",
                                                          "true", "tradable", "enabled") \
                    else "مغلق" if state_raw.lower() in ("closed", "inactive", "unavailable",
                                                         "false", "disabled", "off") \
                    else state_raw
            elif isinstance(state_raw, (int, float)):
                state = "مفتوح" if state_raw else "مغلق"
            else:
                state = "؟"
            rows.append({"symbol": sym, "payout": payout, "state": state})
        rows.sort(key=lambda r: (r["payout"] or 0), reverse=True)
        return rows

    # ─────────── 3) الشموع التاريخية بترقيم صفحات ───────────
    def cmd_candles(self):
        sym = choose_from_list("اختر الأصل (مثال: EURUSD-OTC أو BTCUSD):", self.asset_symbols)
        if not sym:
            return
        tf = input_default("الإطار الزمني", "M1").upper()
        if tf not in TIMEFRAMES:
            print(f"{C.RED}إطار غير معروف. المتاح: {', '.join(TIMEFRAMES)}{C.RESET}")
            return
        count = input_default("عدد الشموع في الدفعة", "300")
        try:
            count = max(10, min(int(float(count)), 5000))
        except ValueError:
            count = 300

        tf_minutes = TIMEFRAMES[tf]
        end_ms: Optional[float] = None   # None = الآن
        candles: list[CandleData] = []

        def load():
            nonlocal candles, end_ms
            print(f"{C.DIM}… جلب الشموع (النهاية: "
                  f"{ts_to_str((end_ms or time.time()*1000)/1000)})…{C.RESET}")
            candles, err = self.probe.fetch_candles(sym, tf, count, end_ms)
            if err:
                print(f"{C.RED}{err}{C.RESET}")
                return False
            if candles:
                n = len(candles)
                print(f"{C.GREEN}✓ وصلت {n} شمعة من السيرفر"
                      f"{f' (طلبت {count})' if n != count else ''}{C.RESET}")
                self._show_candles(sym, tf, candles)
            return bool(candles)

        if not load():
            return

        # ── حلقة التمرير للخلف/الأمام ──
        while True:
            print(f"""
{C.BOLD}التمرير:{C.RESET} {C.YELLOW}b{C.RESET}=دفعة أقدم ({count} شمعة) | {C.YELLOW}f{C.RESET}=دفعة أحدث | {C.YELLOW}1d{C.RESET}=يوم للخلف | {C.YELLOW}2d{C.RESET}=يومان للخلف | {C.YELLOW}5d{C.RESET}=خمسة أيام
      {C.YELLOW}gd{C.RESET}=اذهب لتاريخ محدد | {C.YELLOW}s{C.RESET}=حفظ CSV | {C.YELLOW}m{C.RESET}=تغيير عدد الدفعة | {C.YELLOW}q{C.RESET}=خروج""")
            cmd = input("تمرير > ").strip().lower()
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
                count = max(10, min(int(float(input_default("عدد الشموع", str(count)))), 5000))
                continue
            elif cmd == "s":
                self._save_candles_csv(sym, tf, candles)
                continue
            elif cmd == "gd":
                dstr = input("تاريخ النهاية (YYYY-MM-DD [HH:MM]): ").strip()
                try:
                    dt = datetime.strptime(dstr, "%Y-%m-%d %H:%M")
                except ValueError:
                    try:
                        dt = datetime.strptime(dstr, "%Y-%m-%d")
                    except ValueError:
                        print(f"{C.RED}تاريخ غير مفهوم{C.RESET}")
                        continue
                end_ms = dt.timestamp() * 1000
            elif re.fullmatch(r"(\d+(?:\.\d+)?)d", cmd):
                days = float(cmd[:-1])
                end_ms = candles[0].ts * 1000 - days * 86400 * 1000
            elif cmd == "":
                return
            else:
                print(f"{C.DIM}أمر غير معروف{C.RESET}")
                continue
            load()

    def _show_candles(self, sym: str, tf: str, candles: list[CandleData]):
        print(f"\n{C.BOLD}— شموع {sym} [{tf}] — الأحدث أولاً (آخر 20 شمعة) —{C.RESET}")
        for cd in candles[-20:][::-1]:
            color = C.GREEN if cd.c >= cd.o else C.RED
            print(f"  {ts_to_str(cd.ts)}  {color}O:{cd.o:g} H:{cd.h:g} "
                  f"L:{cd.l:g} C:{cd.c:g}{C.RESET}"
                  + (f"  V:{cd.v:g}" if cd.v else ""))
        # إحصاء سريع
        ups = sum(1 for c in candles if c.c >= c.o)
        first, last = candles[0], candles[-1]
        chg = (last.c / first.c - 1) * 100 if first.c else 0
        print(f"{C.DIM}  المدى: {ts_to_str(first.ts)} ← {ts_to_str(last.ts)}"
              f" | صاعدة {ups}/{len(candles)} ({ups/len(candles)*100:.0f}%)"
              f" | تغير الفترة: {chg:+.3f}٪{C.RESET}")

    def _save_candles_csv(self, sym: str, tf: str, candles: list[CandleData]):
        safe = re.sub(r"[^A-Za-z0-9_-]+", "_", f"{sym}_{tf}")
        path = os.path.join(os.path.dirname(os.path.abspath(__file__)),
                            f"candles_{safe}_{int(time.time())}.csv")
        with open(path, "w", encoding="utf-8") as f:
            f.write("timestamp,datetime,open,high,low,close,volume\n")
            for c in candles:
                f.write(f"{int(c.ts)},{ts_to_str(c.ts)},{c.o},{c.h},{c.l},{c.c},{c.v}\n")
        print(f"{C.GREEN}✓ حُفظت {len(candles)} شمعة في: {path}{C.RESET}")

    # ─────────── 4) تنفيذ صفقة (حساب تجريبي) ───────────
    def cmd_trade(self):
        print(f"\n{C.CYAN}— تنفيذ صفقة على الحساب التجريبي —{C.RESET}")
        bal = self.auth.balance()
        if bal:
            self._print_balance(bal)

        sym = choose_from_list("الأصل:", self.asset_symbols)
        if not sym:
            return
        direction = input("الاتجاه  [b]=شراء/صعود  [s]=بيع/هبوط: ").strip().lower()
        if direction not in ("b", "s", "buy", "sell", "شراء", "بيع"):
            print(f"{C.RED}اتجاه غير صالح{C.RESET}")
            return
        is_buy = direction in ("b", "buy", "شراء")
        try:
            amount = float(input_default("المبلغ بالدولار", "10"))
            assert amount > 0
        except (ValueError, AssertionError):
            print(f"{C.RED}مبلغ غير صالح{C.RESET}")
            return
        print(f"{C.DIM}مدة انتهاء شائعة: {', '.join(self._human_dur(d) for d in DURATIONS[:7])}{C.RESET}")
        dur_raw = input_default("المدة (ثوانٍ أو بصيغة 1m/2m/5m/1h)", "60")
        try:
            duration = self._parse_duration(dur_raw)
            assert duration > 0
        except (ValueError, AssertionError):
            print(f"{C.RED}مدة غير صالحة{C.RESET}")
            return

        print(f"\n{C.BOLD}مراجعة الصفقة:{C.RESET}")
        print(f"  الأصل: {sym} | الاتجاه: {'شراء ↑' if is_buy else 'بيع ↓'}"
              f" | المبلغ: ${amount:g} | المدة: {self._human_dur(duration)}"
              f" | النوع: تجريبي (ديمو)")
        if not confirm("تنفيذ الصفقة الآن؟"):
            print(f"{C.DIM}(أُلغيت){C.RESET}")
            return

        # ── الصيغ المرشحة لأمر الصفقة (نفس مبدأ الاكتشاف الذاتي) ──
        d = "buy" if is_buy else "sell"
        candidates = [
            {"type": "openTrade", "data": {"symbol": sym, "direction": d, "amount": amount,
                                           "duration": duration, "account": "demo"}},
            {"type": "openTrade", "data": {"symbol": sym, "direction": d, "amount": amount,
                                           "duration": duration, "isDemo": True}},
            {"type": "trade", "data": {"symbol": sym, "direction": d, "amount": amount,
                                       "duration": duration, "account": "demo"}},
            {"type": "createTrade", "data": {"asset": sym, "direction": d, "amount": amount,
                                            "expiration": duration, "account": "demo"}},
            {"type": "placeTrade", "data": {"symbol": sym, "side": d, "amount": amount,
                                            "durationSeconds": duration, "demo": True}},
            {"type": "openTrade", "symbol": sym, "direction": d, "amount": amount,
             "duration": duration, "account": "demo"},
        ]
        known = self.probe.profile.get("trade_msg_index")
        order = [known] if isinstance(known, int) and 0 <= known < len(candidates) \
            else range(len(candidates))
        for idx in order:
            msg = candidates[idx]
            resp, err = self.ws.request(msg, timeout=10)
            note = f"الصيغة #{idx + 1} ({msg.get('type')})"
            if resp is None:
                if "Unknown message type" in (err or ""):
                    continue
                print(f"{C.RED}{note}: {err}{C.RESET}")
                return
            if (resp.get("type") == "error"
                    and "Unknown message type" in str(resp.get("data", {}).get("error", ""))):
                continue
            if resp.get("type") == "error":
                e = resp.get("data", {}).get("error", resp)
                print(f"{C.YELLOW}{note}: رفض السيرفر الطلب — {e}{C.RESET}")
                print(f"{C.DIM}راجع السجل: {TRAFFIC_LOG}{C.RESET}")
                return
            self.probe.profile["trade_msg_index"] = idx
            self.probe.save_profile()
            print(f"{C.GREEN}✓ قُبل الأمر عبر {note}{C.RESET}")
            print(f"  الرد: {json.dumps(resp, ensure_ascii=False)[:300]}")
            self._wait_result_hint(sym)
            return
        print(f"{C.RED}لم تقبل أي صيغة — راجع السجل وشاركه لضبط الصيغة الفعلية.{C.RESET}")

    def _wait_result_hint(self, sym: str):
        print(f"{C.DIM}تُسجَّل رسائل نتيجة الصفقة تلقائياً في السجل؛"
              f" استخدم القائمة 5 لتتبع الصفقات المفتوحة، أو 7 لعرض آخر الرسائل.{C.RESET}")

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
            return f"{sec}ث"
        if sec < 3600:
            return f"{sec // 60}د"
        if sec < 86400:
            h, m = divmod(sec, 3600)
            return f"{h}س" + (f"{m // 60}د" if m >= 60 else "")
        return f"{sec // 86400}ي"

    # ─────────── 5) الصفقات المفتوحة والمعلّقة ───────────
    def cmd_trades_list(self):
        print(f"""
{C.BOLD}الصفقات:{C.RESET}
 {C.BOLD}1){C.RESET} الصفقات المفتوحة (الحية)
 {C.BOLD}2){C.RESET} إنشاء أمر معلّق/مؤجّل (Pending Trade)
 {C.BOLD}3){C.RESET} إلغاء أمر معلّق
 {C.BOLD}4){C.RESET} سجل آخر رسائل الصفقات من القناة
 {C.BOLD}0){C.RESET} رجوع""")
        c = input("> ").strip()
        if c == "1":
            self._request_list("الصفقات المفتوحة", [
                {"type": "getOpenTrades"},
                {"type": "openTrades"},
                {"type": "getActiveTrades"},
                {"type": "getTrades", "data": {"status": "open"}},
                {"type": "trades", "data": {"status": "open"}},
            ], "trades_list")
        elif c == "2":
            self._create_pending()
        elif c == "3":
            self._cancel_pending()
        elif c == "4":
            self._show_trades_from_log()

    def _create_pending(self):
        print(f"\n{C.CYAN}— إنشاء أمر معلّق (ينفّذ تلقائياً عند سعر/وقت محدد) —{C.RESET}")
        sym = choose_from_list("الأصل:", self.asset_symbols)
        if not sym:
            return
        direction = input("الاتجاه  [b]=شراء  [s]=بيع: ").strip().lower()
        is_buy = direction in ("b", "buy", "شراء")
        try:
            amount = float(input_default("المبلغ بالدولار", "10"))
            duration = self._parse_duration(input_default("المدة بعد التفعيل", "60"))
            trigger = float(input("سعر التفعيل (اتركه فارغاً للتفعيل الزمني): ").strip() or "nan")
        except ValueError:
            print(f"{C.RED}إدخال غير صالح{C.RESET}")
            return
        when = input("وقت التفعيل (YYYY-MM-DD HH:MM — فارغ = فوري عند السعر): ").strip()
        candidates = []
        base = {"symbol": sym, "direction": "buy" if is_buy else "sell", "amount": amount,
                "duration": duration, "account": "demo"}
        if trigger == trigger:  # ليس NaN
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
        candidates.append({"type": "createPendingTrade", "data": base})  # الحد الأدنى
        for msg in candidates:
            resp, err = self.ws.request(msg, timeout=10)
            if resp is None and "Unknown message type" in (err or ""):
                continue
            if resp and resp.get("type") == "error" and "Unknown message type" in \
                    str(resp.get("data", {}).get("error", "")):
                continue
            print(f"{C.GREEN}✓ أُرسل الأمر ({msg.get('type')}){C.RESET}")
            print(f"  الرد: {json.dumps(resp or err, ensure_ascii=False)[:300]}")
            return
        print(f"{C.RED}لم تقبل أي صيغة للأمر المعلّق — شارك السجل للضبط.{C.RESET}")

    def _cancel_pending(self):
        order_id = input("معرّف الأمر المعلّق (من قائمة الأوامر/السجل): ").strip()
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
            print(f"الرد: {json.dumps(resp or err, ensure_ascii=False)[:300]}")
            return
        print(f"{C.RED}لم تقبل أي صيغة.{C.RESET}")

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
            print(json.dumps(resp or {"خطأ": err}, ensure_ascii=False, indent=1)[:3000])
            return
        print(f"{C.YELLOW}لم تقبل أي صيغة — جرّب السجل (خيار 4).{C.RESET}")

    def _show_trades_from_log(self):
        """اعرض آخر الرسائل التي تحمل كلمات صفقات من ملف السجل."""
        if not os.path.exists(TRAFFIC_LOG):
            print(f"{C.DIM}لا يوجد سجل بعد.{C.RESET}")
            return
        hits = []
        with open(TRAFFIC_LOG, encoding="utf-8") as f:
            for line in f:
                if re.search(r"trade|order|position|deal", line, re.I):
                    hits.append(line.strip())
        if not hits:
            print(f"{C.DIM}لا رسائل صفقات في السجل بعد.{C.RESET}")
            return
        for line in hits[-15:]:
            print("  " + line[:240])

    # ─────────── 6) الرصيد وضبط الديمو ───────────
    def cmd_balance(self):
        bal = self.auth.balance()
        if bal:
            self._print_balance(bal)
        else:
            print(f"{C.YELLOW}تعذّر جلب الرصيد عبر REST.{C.RESET}")
        print(f"""
{C.BOLD}خيارات الحساب التجريبي:{C.RESET}
 {C.BOLD}1){C.RESET} تعيين رصيد الديمو (مثال 10000)
 {C.BOLD}2){C.RESET} تصفير الديمو وإعادة 10,000$
 {C.BOLD}0){C.RESET} رجوع""")
        c = input("> ").strip()
        if c == "1":
            try:
                amount = float(input("رصيد الديمو الجديد: "))
                data = self.auth.demo_set(amount)
                print(f"الرد: {json.dumps(data, ensure_ascii=False)[:200]}")
            except ValueError:
                print(f"{C.RED}رقم غير صالح{C.RESET}")
        elif c == "2":
            data = self.auth.demo_reset()
            print(f"الرد: {json.dumps(data, ensure_ascii=False)[:200]}")

    # ─────────── 7) حالة القناة ───────────
    def cmd_channel(self):
        if not self.ws:
            print("لا قناة.")
            return
        print(f"""
{C.BOLD}— حالة القناة —{C.RESET}
 متصل: {'نعم' if self.ws.connected.is_set() else 'لا'}
 مصادَق: {'نعم' if self.ws.authenticated.is_set() else 'لا'}
 رسائل مستلمة: {self.ws.messages_in}
 آخر pong: {'—' if not self.ws.last_pong else f'قبل {time.time() - self.ws.last_pong:.0f}s'}
 فرق ساعة السيرفر: {self.ws.server_offset_ms:+.0f}ms
 مواضيع مشترك بها: {self.ws._subscribed_topics}
 صيغ مكتشفة: {json.dumps(self.probe.profile, ensure_ascii=False)}
 سجل الحركة: {TRAFFIC_LOG}""")
        if confirm("عرض آخر 10 رسائل من السجل؟", default_yes=True):
            if os.path.exists(TRAFFIC_LOG):
                with open(TRAFFIC_LOG, encoding="utf-8") as f:
                    lines = f.readlines()
                for line in lines[-10:]:
                    print("  " + line.strip()[:260])
            else:
                print(f"{C.DIM}السجل فارغ.{C.RESET}")

    def cmd_relogin(self):
        """إعادة تسجيل الدخول عند انتهاء الجلسة — يغلق القناة ويعيد كامل المسار."""
        print(f"\n{C.CYAN}— إعادة تسجيل الدخول —{C.RESET}")
        if self.ws:
            self.ws.close()
        time.sleep(0.5)
        if self.do_login():
            print(f"{C.GREEN}✓ جلسة جديدة موثّقة — تابع العمل.{C.RESET}")
        else:
            self._status_line = "تعذّر إعادة الدخول — جرّب L مجدداً"

    def cmd_exit(self):
        self._running = False
        print(f"{C.DIM}إغلاق القناة…{C.RESET}")
        if self.ws:
            self.ws.close()
        print(f"{C.CYAN}إلى اللقاء 👋{C.RESET}")


# ════════════════════════ نقطة الدخول ════════════════════════
def main() -> int:
    signal.signal(signal.SIGINT, signal.default_int_handler)
    app = TradoWixApp()
    app.banner()
    try:
        if not app.do_login():
            print(f"\n{C.RED}تعذّر تسجيل الدخول — أعد المحاولة بحساب صالح.{C.RESET}")
            print(f"{C.DIM}تذكير: التسجيل لأول مرة يتطلب متصفحاً حقيقياً (تحدي Cloudflare)،"
                  f" ثم استخدم بريدك وكلمة سرك هنا.{C.RESET}")
            return 1
        app.main_menu()
    except (KeyboardInterrupt, EOFError):
        print(f"\n{C.YELLOW}خروج مبكر.{C.RESET}")
        if app.ws:
            app.ws.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
