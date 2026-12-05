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
        """نبض كل 20ث + مراقب جمود: إن انقطعت pong أكثر من 90ث والقناة "متصلة"
        فالوصلة ميتة فعلياً — نغلقها قسراً لتدخل دورة إعادة الاتصال
        (نفس مبدأ handlePongMissed→forceReconnect في كود المنصة — القناة لا تنام)."""
        while not self.closed_by_user:
            time.sleep(20)
            if self.closed_by_user:
                return
            if not self.connected.is_set():
                continue
            stale_for = time.time() - (self.last_pong or 0)
            if self.last_pong and stale_for > 90 and not self.session_expired:
                self._status(f"لا pong منذ {stale_for:.0f}s — إعادة اتصال قسرية")
                try:
                    self.ws.close()
                except Exception:
                    pass
            else:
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


def extract_closed_trades(payload: Any) -> list[dict]:
    """استخرج صفقات (مفتوحة/مغلقة) من أي بنية — يبحث عن مصفوفات كائنات صفقات.

    يتعرف على الصفقة بوجود رمز أصل + مبلغ، أو ربح/نتيجة — ويوحّد الحقول الشائعة.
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
                m = re.search(r"(\d{4})-(\d{2})-(\d{2})", ts)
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
                found.append(node)      # صفقة واحدة داخل الرسالة (dict مباشر)
                return
            for v in node.values():
                if isinstance(v, (list, dict)):
                    walk(v)

    walk(payload)
    out = [norm(r) for r in found]
    out = [t for t in out if t["symbol"] != "?" or t["amount"] is not None]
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

    # ── الصفقات المغلقة/السجل ──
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

    # ── الصفقات المفتوحة ──
    OPEN_TRADE_MSGS: list[dict] = [
        {"type": "getOpenTrades"},
        {"type": "openTrades"},
        {"type": "getActiveTrades"},
        {"type": "getTrades", "data": {"status": "open"}},
        {"type": "trades", "data": {"status": "open"}},
    ]

    # ── أزواج قيم الاتجاه (تُجرّب بالترتيب عند رفض السيرفر للقيمة) ──
    DIRECTION_PAIRS: list[tuple[str, str]] = [
        ("call", "put"),
        ("up", "down"),
        ("buy", "sell"),
        ("higher", "lower"),
        ("rise", "fall"),
        ("1", "0"),
    ]

    # ── الصفقة: صيغ مرشحة بالحقول العلوية أولاً (رد السيرفر الفعلي أثبت أن
    #    التحقق يقع على الحقول العلوية: "Missing required fields: symbol, direction, amount")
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

    # خريطة قيم للحقول التي قد يطالب بها السيرفر في "Missing required fields"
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
        """محرك صفقة تكيّفي: يتعلم من ردود السيرفر نفسها.

        - "Missing required fields: a, b" ⇒ يضيف الحقول المطلوبة فوراً ويعيد المحاولة
        - "Invalid direction" (أو قيمة اتجاه مرفوضة) ⇒ يبدّل زوج قيم الاتجاه
        - "Unknown message type" ⇒ يجرّب الصيغة التالية
        - يثبّت الصيغة الفائزة في ملف التعريف للمرات القادمة
        يعيد (الرد، الخطأ، ملاحظة الصيغة الفائزة/الرسالة التشخيصية).
        """
        d_idx_known = self.profile.get("trade_direction_pair", 0)
        t_idx_known = self.profile.get("trade_msg_index")
        t_order = ([t_idx_known] if isinstance(t_idx_known, int)
                   and 0 <= t_idx_known < len(self.TRADE_BUILDERS)
                   else list(range(len(self.TRADE_BUILDERS))))
        # أزواج الاتجاه: كلها بالترتيب، والمحفوظ أولاً (حتى نتمكن من التدوير عند الرفض)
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
                # حتى 4 جولات تكيّف على نفس الصيغة (السيرفر يعلّمنا الحقول واحدة
                # تلو الأخرى أحياناً)
                for adapt in range(4):
                    resp, err = self.ws.request(msg, timeout=10)
                    note = f"{msg.get('type')} + direction='{d}'"
                    last_note = f"{note}: {err or (resp or {}).get('type')}"
                    if resp is None:
                        if "Unknown message type" in (err or ""):
                            break                      # الصيغة غير معروفة — التالية
                        return None, f"{note}: {err}", note
                    rerr = str((resp.get("data") or {}).get("error")
                               or (resp.get("data") or {}).get("Error")
                               or resp.get("message") or resp.get("error") or "")
                    if "Unknown message type" in rerr:
                        break
                    if resp.get("type") == "error":
                        low = rerr.lower()
                        # 1) السيرفر يعلّمنا أسماء الحقول الناقصة — أضفها/عاكسها وأعد
                        #    (نستخرج الأسماء من النص الأصلي للحفاظ على camelCase)
                        m = re.search(r"[Mm]issing (?:required )?fields?:?\s*(.+)", rerr)
                        if m:
                            wanted = re.findall(r"[a-zA-Z_]+", m.group(1))
                            values = self._trade_field_values(symbol, d, amount, duration)
                            added = False
                            data = msg.get("data") if isinstance(msg.get("data"), dict) \
                                else None
                            # إن طلب حقولاً موجودة علوياً فالسيرفر يبحث داخل data — أنشئها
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
                                        target[w] = msg[w]     # عاكس القيمة الموجودة
                                        added = True
                            if added:
                                continue            # جولة تكيّف جديدة بنفس الصيغة
                        # 2) قيمة اتجاه مرفوضة ⇒ زوج القيم التالي
                        if "direction" in low and ("invalid" in low or "must be" in low
                                                    or "not allowed" in low
                                                    or "unknown" in low):
                            break                  # جرّب زوج اتجاه آخر
                        # 3) رفض منطقي (رصيد، سوق مغلق…) — أظهره كما هو
                        return None, f"{note}: {rerr}", note
                    # ✦ قُبلت الصفقة — ثبّت الصيغة والقيم
                    self.profile["trade_msg_index"] = t_idx
                    self.profile["trade_direction_pair"] = d_idx
                    self.profile["trade_direction_buy"] = d_buy
                    self.profile["trade_direction_sell"] = d_sell
                    self.profile["trade_msg_shape"] = _shape(resp)
                    self.save_profile()
                    return resp, None, note
        return None, last_note or "استنفدت كل الصيغ", last_note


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

    # ── الصفقات المغلقة/المفتوحة (نفس مبدأ الاكتشاف الذاتي) ──
    def _fetch_trade_list(self, msgs: list[dict], profile_key: str,
                          extractor: Callable[[Any], list]) -> tuple[list[dict], Optional[str]]:
        known = self.profile.get(profile_key)
        order = [known] if isinstance(known, int) and 0 <= known < len(msgs) \
            else list(range(len(msgs)))
        for idx in order:
            msg = dict(msgs[idx])
            self.recent.clear()
            resp, err = self.ws.request(msg, timeout=10)
            note = f"الصيغة #{idx + 1} ({msg.get('type')})"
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
        return [], "استنفدت كل الصيغ المرشحة"

    def fetch_closed_trades(self) -> tuple[list[dict], Optional[str]]:
        return self._fetch_trade_list(self.CLOSED_TRADE_MSGS, "closed_trades_msg_index",
                                      extract_closed_trades)

    def fetch_open_trades(self) -> tuple[list[dict], Optional[str]]:
        return self._fetch_trade_list(self.OPEN_TRADE_MSGS, "open_trades_msg_index",
                                      extract_closed_trades)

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
 {C.BOLD}8){C.RESET} الصفقات المغلقة والنتائج (WIN/LOSS)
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
                    print(f"\n{C.YELLOW}(إلغاء){C.RESET}")
                except Exception as e:  # noqa: BLE001
                    print(f"{C.RED}خطأ غير متوقع: {e}{C.RESET}")

    # ─────────── 1) الأسعار اللحظية (بث لا يتوقف) ───────────
    def cmd_live_price(self):
        sym = choose_from_list("Live price — اختر الأصل:", self.asset_symbols)
        if not sym:
            return
        print(f"\n{C.CYAN}— LIVE PRICE: {sym} — (Ctrl+C للعودة للقائمة){C.RESET}")
        print(f"{C.DIM}البث لا يتوقف: مراقب صمت يعيد الاشتراك تلقائياً، والقناة"
              f" تعيد الاتصال بنفسها عند أي انقطاع.{C.RESET}")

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
            # الرسالة تخصنا إن ذكرت رمزنا، أو كانت سعراً مجرداً بلا رمز أصل آخر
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
        print(f"{C.DIM}مواضيع الاشتراك: {topics}{C.RESET}")
        try:
            while True:                      # ← لا حد زمني — البث لا ينام
                time.sleep(1.0)
                silent_for = time.time() - last_tick["t"]
                if silent_for > 12 and not self.ws.session_expired:
                    # مراقب الصمت: أعد الاشتراك + اطلب سعراً صريحاً
                    resub_count["n"] += 1
                    last_tick["t"] = time.time()          # منع التكرار الأعمى
                    print(f"\n{C.YELLOW}[watchdog] لا بيانات منذ {silent_for:.0f}s"
                          f" — إعادة اشتراك ({resub_count['n']}){C.RESET}")
                    self.ws._resubscribe()
                    self.ws.send({"type": "getQuote", "data": {"symbol": sym}})
                    self.ws.send({"type": "getPrice", "data": {"symbol": sym}})
                    self.ws.send({"type": "subscribe", "topics": [t for t in topics]})
                if not self.ws.authenticated.is_set() and not self.ws.session_expired:
                    print(f"{C.YELLOW}[reconnecting… القناة تعيد الاتصال بنفسها —"
                          f" البث سيعود تلقائياً]{C.RESET}")
                    time.sleep(2)
        except KeyboardInterrupt:
            pass
        print(f"\n{C.DIM}(توقف البث بالطلب — ticks: {ticks['n']} | HI {hi['v']} | LO {lo['v']})"
              f"{C.RESET}")

    def _find_price(self, msg: dict) -> Optional[float]:
        """استخرج قيمة سعرية من أي شكل رسالة شائع (يشمل المتداخل والمصفوفات)."""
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

    # ─────────── 2) قائمة الأصول (عرض إنجليزي دقيق) ───────────
    def cmd_assets(self):
        print(f"\n{C.CYAN}— ASSET LIST (payout % + status) —{C.RESET}")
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
        filt = input(f"{C.DIM}فلتر بالاسم (Enter = الكل): {C.RESET}").strip().upper()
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
        # تفاصيل خام دقيقة لأداة واحدة
        want = input(f"{C.DIM}SYMBOL للتفاصيل الخام الكاملة (Enter = رجوع): {C.RESET}").strip().upper()
        if want:
            for a in assets:
                sym = str(a.get("symbol") or a.get("asset") or a.get("name")
                          or a.get("code") or a.get("instrument") or a.get("pair") or "")
                if sym.upper() == want:
                    print(json.dumps(a, ensure_ascii=False, indent=1)[:2000])
                    return
            print(f"{C.YELLOW}غير موجود في القائمة الحالية.{C.RESET}")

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

        # ── المحرك التكيّفي: يتعلم الحقول من ردود السيرفر نفسها ──
        # (رد حي فعلي من السيرفر: "Missing required fields: symbol, direction, amount"
        #  ⇒ الصيغة الأولى الآن تحمل هذه الحقول بالضبط في المستوى الأعلى)
        resp, err, note = self.probe.place_trade(sym, is_buy, amount, duration)
        if resp is None:
            print(f"{C.RED}✗ لم تُنفَّذ الصفقة — {err}{C.RESET}")
            print(f"{C.DIM}راجع السجل: {TRAFFIC_LOG}{C.RESET}")
            return
        print(f"{C.GREEN}✓ نُفِّذت الصفقة عبر: {note}{C.RESET}")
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
            print(f"  معرّف الصفقة: {trade_id}"
                  + (f" | سعر الدخول: {entry:g}" if entry else ""))
        self._watch_trade_result(sym, trade_id, duration)

    def _watch_trade_result(self, sym: str, trade_id: Optional[str], duration: int):
        """تتبع نتيجة الصفقة حية: يعرض السعر الجاري + النتيجة فور وصولها."""
        print(f"\n{C.DIM}— تتبع الصفقة (Ctrl+C للخروج للتتبع الخلفي) —{C.RESET}")
        done = {"hit": False}

        def on_msg(msg: dict):
            mtype = str(msg.get("type", ""))
            s = json.dumps(msg, ensure_ascii=False)
            mine = (trade_id and trade_id in s) or \
                   (sym.lower() in s.lower() and mtype.lower() in
                    ("tradeclosed", "tradesettled", "traderesult", "tradewon", "tradelost",
                     "tradeupdate", "tradeexpired", "closeTrade", "tradeClosed",
                     "positionclosed", "tradeupdated"))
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
                    col = C.GREEN if (status == "win" or (profit or 0) >= 0) else C.RED
                    word = "ربح ✓" if (status == "win" or (profit or 0) >= 0) else "خسارة ✗"
                    print(f"\n{col}{C.BOLD}★ نتيجة الصفقة: {word}"
                          + (f" | الربح: ${profit:+.2f}" if profit is not None else "")
                          + (f" | سعر الإغلاق: {exit_p:g}" if exit_p else "")
                          + f"{C.RESET}")
                    print(f"{C.DIM}الرد الكامل: {s[:400]}{C.RESET}")
                    return

        self.ws.on("*", on_msg)
        try:
            deadline = time.time() + duration + 90     # سماحية 90ث بعد انتهاء المدة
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
            print(f"\n{C.YELLOW}لم تصل رسالة نتيجة خلال المهلة — راجع القائمة 8"
                  f" (الصفقات المغلقة) لجلب النتيجة.{C.RESET}")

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
            rows, err = self.probe.fetch_open_trades()
            if rows:
                self._print_trade_table(rows)
            else:
                print(f"{C.YELLOW}تعذّر جلب الصفقات المفتوحة: {err or 'لا رد'}{C.RESET}"
                      f"{C.DIM} — جرّب خيار 4 (سجل رسائل الصفقات).{C.RESET}")
        elif c == "2":
            self._create_pending()
        elif c == "3":
            self._cancel_pending()
        elif c == "4":
            self._show_trades_from_log()

    # ─────────── 8) الصفقات المغلقة (النتائج) ───────────
    def cmd_closed_trades(self):
        print(f"\n{C.CYAN}— Closed trades & results —{C.RESET}")
        rows, err = self.probe.fetch_closed_trades()
        if not rows:
            # مسار احتياطي عبر REST (إن وُجد endpoint للسجل)
            rows = self._closed_trades_rest()
        if not rows:
            print(f"{C.YELLOW}تعذّر جلب سجل الصفقات المغلقة: {err or 'لا رد'}{C.RESET}")
            print(f"{C.DIM}نصيحة: نفّذ صفقة تجريبية (خيار 4) وستُتتبَّع نتيجتها مباشرة،"
                  f" ثم شارك {TRAFFIC_LOG} لضبط صيغة السجل.{C.RESET}")
            return
        self._print_trade_table(rows)

    def _closed_trades_rest(self) -> list[dict]:
        """جرّب مسارات REST الشائعة لسجل الصفقات (بكوكي الجلسة) — 404 يعني لا شيء."""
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
                print(f"{C.DIM}(جُلبت عبر REST: {path}){C.RESET}")
                break
        return out

    @staticmethod
    def _print_trade_table(rows: list[dict]):
        """جدول صفقات دقيق بالإنجليزية: TIME | SYMBOL | DIR | AMOUNT | ENTRY→EXIT | RESULT."""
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
        if n and confirm("عرض الرد الخام لصفقة معينة؟ (معرّفها/رقمها)", default_yes=False):
            i = input("رقم الصفقة في الجدول [1-N]: ").strip()
            if i.isdigit() and 1 <= int(i) <= n:
                print(json.dumps(rows[int(i) - 1], ensure_ascii=False, indent=1)[:1500])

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
