from collections import deque
from datetime import datetime, timezone, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
import threading
import time
import urllib.parse
import uuid

import httpx

BASE_URL = "https://shop.kitkart.pro"
PRODUCT_ID = os.environ.get("KITKART_PRODUCT_ID", "#PR-2F55EB")
TARGET_QTY = int(os.environ.get("KITKART_TARGET_QTY", "2"))
MAX_SPEND = float(os.environ.get("KITKART_MAX_SPEND", "17.0"))
TARGET_RPM = float(os.environ.get("KITKART_RPM", "119.0"))
PORT = int(os.environ.get("PORT", "7860"))
STATUS_TOKEN = os.environ.get("STATUS_TOKEN", "").strip()
VN_TZ = timezone(timedelta(hours=7))

state_lock = threading.Lock()
STATE = {
    "started_at": datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S UTC+7"),
    "status": "starting",
    "checks": 0,
    "rpm_window": 0,
    "last_lat_ms": None,
    "last_stock": 0,
    "remaining_qty": TARGET_QTY,
    "spent": 0.0,
    "balance": None,
    "orders": [],
    "logs": deque(maxlen=40),
}


def log_msg(msg: str):
    ts = datetime.now(VN_TZ).strftime("%Y-%m-%d %H:%M:%S")
    line = f"[{ts}] {msg}"
    print(line, flush=True)
    with state_lock:
        STATE["logs"].append(line)


def poll_pending(client: httpx.Client, order_id: str, max_wait_s: float = 60.0):
    enc = urllib.parse.quote(order_id, safe="")
    deadline = time.monotonic() + max_wait_s
    while time.monotonic() < deadline:
        r = client.get(f"/api/v1/shop/orders/{enc}")
        data = r.json() if "json" in r.headers.get("content-type", "") else {}
        log_msg(f"Poll {order_id}: HTTP {r.status_code} status={data.get('status')}")
        if r.status_code == 200 and str(data.get("status", "")).lower() in ("completed", "failed", "refunded", "canceled"):
            return data
        if r.status_code == 429:
            time.sleep(float(r.headers.get("Retry-After") or 5))
            continue
        time.sleep(1.5)
    return {"error": "poll_timeout"}


def place_order(client: httpx.Client, qty: int):
    idem = str(uuid.uuid4())
    payload = {"productId": PRODUCT_ID, "quantity": qty}
    for attempt in range(5):
        try:
            r = client.post("/api/v1/shop/orders", json=payload, headers={"Idempotency-Key": idem})
            data = r.json() if "json" in r.headers.get("content-type", "") else {"raw": r.text[:300]}
        except Exception as e:
            log_msg(f"Order network err (attempt {attempt + 1}): {e}")
            time.sleep(1.0)
            continue
        log_msg(f"POST /orders qty={qty} attempt={attempt + 1}: HTTP {r.status_code} -> {json.dumps(data, ensure_ascii=False)[:300]}")
        if r.status_code == 200:
            return True, data
        if r.status_code == 202 and data.get("orderId"):
            fin = poll_pending(client, data["orderId"])
            return str(fin.get("status", "")).lower() == "completed", fin
        if r.status_code == 409 and data.get("error") == "order_processing":
            time.sleep(float(r.headers.get("Retry-After") or 1.5))
            continue
        if r.status_code == 429:
            time.sleep(float(r.headers.get("Retry-After") or 2.0))
            continue
        if r.status_code >= 500:
            time.sleep(1.0)
            continue
        return False, data
    return False, {"error": "max_retries_exceeded"}


def monitor_loop():
    api_key = os.environ.get("KITKART_API_KEY", "").strip()
    if not api_key:
        with state_lock:
            STATE["status"] = "error_missing_KITKART_API_KEY"
        log_msg("ERROR: KITKART_API_KEY env secret is missing!")
        return

    headers = {
        "X-API-Key": api_key,
        "User-Agent": "kitkart-cloud-monitor/1.0",
        "Accept": "application/json",
    }
    client = httpx.Client(base_url=BASE_URL, headers=headers, timeout=15.0, http2=True)
    enc_pid = urllib.parse.quote(PRODUCT_ID, safe="")

    try:
        rb = client.get("/api/v1/shop/balance")
        bal = rb.json() if rb.status_code == 200 else {}
        cur_bal = float(bal.get("balance") or 0)
        with state_lock:
            STATE["balance"] = cur_bal
            STATE["status"] = "waiting_for_topup" if cur_bal < 7.0 else "monitoring"
        log_msg(f"Startup OK: balance={bal}")

        while cur_bal < 7.0:
            time.sleep(30.0)
            try:
                rb = client.get("/api/v1/shop/balance")
                if rb.status_code == 200:
                    cur_bal = float((rb.json() or {}).get("balance") or 0)
                    with state_lock:
                        STATE["balance"] = cur_bal
                        STATE["status"] = "waiting_for_topup" if cur_bal < 7.0 else "monitoring"
            except Exception as e:
                log_msg(f"Balance wait err: {e}")

        remaining = TARGET_QTY
        spent = 0.0
        target_rpm = max(1.0, min(119.0, TARGET_RPM))
        period = 60.0 / target_rpm
        req_window = deque()

        while remaining > 0:
            loop_start = time.monotonic()
            while req_window and (loop_start - req_window[0]) >= 60.05:
                req_window.popleft()
            if len(req_window) >= int(target_rpm):
                wait_s = 60.06 - (loop_start - req_window[0])
                if wait_s > 0:
                    time.sleep(wait_s)
                loop_start = time.monotonic()
                while req_window and (loop_start - req_window[0]) >= 60.05:
                    req_window.popleft()

            req_window.append(time.monotonic())
            t0 = time.perf_counter()
            try:
                r = client.get(f"/api/v1/shop/products/{enc_pid}")
                lat_ms = round((time.perf_counter() - t0) * 1000, 1)
            except Exception as e:
                log_msg(f"Poll err: {e}")
                time.sleep(1.0)
                continue

            if r.status_code == 429:
                ra = float(r.headers.get("Retry-After") or 5.0)
                log_msg(f"429 rate limited, sleeping {ra}s")
                time.sleep(ra)
                continue

            if r.status_code != 200:
                log_msg(f"HTTP {r.status_code}: {r.text[:200]}")
                time.sleep(1.5)
                continue

            prod = (r.json().get("product") or r.json())
            stock = int(prod.get("stock") or 0)
            price = float(prod.get("price") or 0)

            with state_lock:
                STATE["checks"] += 1
                STATE["rpm_window"] = len(req_window)
                STATE["last_lat_ms"] = lat_ms
                STATE["last_stock"] = stock

            if stock > 0:
                buy_qty = min(remaining, stock)
                est_cost = buy_qty * price
                if spent + est_cost > MAX_SPEND + 0.01:
                    log_msg(f"Aborting: est ${spent + est_cost:.2f} > max ${MAX_SPEND:.2f}")
                    break
                log_msg(f"STOCK DETECTED: stock={stock}, price=${price} -> ordering qty={buy_qty}")
                ok, res = place_order(client, buy_qty)
                if ok:
                    tp = float(res.get("totalPrice") or est_cost)
                    spent += tp
                    remaining -= buy_qty
                    with state_lock:
                        STATE["spent"] = spent
                        STATE["remaining_qty"] = remaining
                        STATE["balance"] = res.get("balance", STATE["balance"])
                        STATE["orders"].append(res)
                    log_msg(f"ORDER COMPLETED: {res.get('orderId')} | qty={buy_qty} | total=${tp}")
                    if remaining <= 0:
                        with state_lock:
                            STATE["status"] = "completed_all"
                        break
                else:
                    if res.get("error") in ("missing_api_key", "invalid_api_key", "plan_required", "customer_blocked", "terms_not_accepted"):
                        with state_lock:
                            STATE["status"] = f"stopped_{res.get('error')}"
                        break

            elapsed = time.monotonic() - loop_start
            if period - elapsed > 0:
                time.sleep(period - elapsed)

        with state_lock:
            if STATE["status"] == "monitoring":
                STATE["status"] = "finished"
        log_msg(f"Monitor exited: remaining={remaining}, spent=${spent:.2f}")
    finally:
        client.close()


class Handler(BaseHTTPRequestHandler):
    def do_HEAD(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.end_headers()

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        qs = urllib.parse.parse_qs(parsed.query)
        req_tok = (qs.get("token") or [""])[0].strip()
        authorized = bool(STATUS_TOKEN) and (req_tok == STATUS_TOKEN)

        with state_lock:
            snap = {
                "started_at": STATE["started_at"],
                "status": STATE["status"],
                "checks": STATE["checks"],
                "rpm_window": STATE["rpm_window"],
                "last_lat_ms": STATE["last_lat_ms"],
                "last_stock": STATE["last_stock"],
                "remaining_qty": STATE["remaining_qty"],
                "spent": STATE["spent"],
                "orders_count": len(STATE["orders"]),
            }
            if authorized:
                snap["balance"] = STATE["balance"]
                snap["orders"] = STATE["orders"]
                snap["logs"] = list(STATE["logs"])

        body = json.dumps(snap, indent=2, ensure_ascii=False).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, format, *args):
        pass


if __name__ == "__main__":
    t = threading.Thread(target=monitor_loop, daemon=True)
    t.start()
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    log_msg(f"HTTP status server listening on :{PORT}")
    srv.serve_forever()
