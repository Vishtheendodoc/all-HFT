# backend/main.py
import os
import time
import csv
import sqlite3
import json
import subprocess
from datetime import datetime
from threading import Thread
from typing import List, Dict
import traceback
import requests
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
from apscheduler.schedulers.background import BackgroundScheduler
from requests.exceptions import RequestException

# ---------- CONFIG (set these via Render environment variables) ----------
DHAN_CLIENT_ID = os.getenv("DHAN_CLIENT_ID", "")
DHAN_ACCESS_TOKEN = os.getenv("DHAN_ACCESS_TOKEN", "")
HEADERS = {
    "client-id": DHAN_CLIENT_ID,
    "access-token": DHAN_ACCESS_TOKEN,
    "Content-Type": "application/json"
}

# CSV of underlyings: must have columns: securityId,symbol
STOCKS_CSV = os.getenv("STOCKS_CSV", "stocks.csv")

# Rate limiting: seconds between successive option chain requests. Default 3s (safe).
RATE_LIMIT_SECONDS = float(os.getenv("RATE_LIMIT_SECONDS", "3"))

# SQLite DB path
DB_PATH = os.getenv("DB_PATH", "option_data.db")

# Backup settings
BACKUP_FOLDER = os.getenv("BACKUP_FOLDER", "backups")
GITHUB_TOKEN = os.getenv("GITHUB_TOKEN")  # required to push backups
GITHUB_REPO = os.getenv("GITHUB_REPO")    # e.g. "username/repo"
GITHUB_BRANCH = os.getenv("GITHUB_BRANCH", "main")
GIT_USERNAME = os.getenv("GIT_USERNAME", "render-backup-bot")
GIT_EMAIL = os.getenv("GIT_EMAIL", "render-bot@example.com")

# Option chain endpoints
EXPIRY_LIST_URL = "https://api.dhan.co/v2/optionchain/expirylist"
OPTION_CHAIN_URL = "https://api.dhan.co/v2/optionchain"

# Retry config
REQUEST_TIMEOUT = 15
MAX_RETRIES = 3
RETRY_BACKOFF = 2  # multiply backoff each retry

# -----------------------------------------------------------------------

app = FastAPI(title="Option Chain Poller")

# Helper DB initialization
def init_db():
    conn = sqlite3.connect(DB_PATH, check_same_thread=False)
    cur = conn.cursor()
    cur.execute("""
    CREATE TABLE IF NOT EXISTS option_snapshots (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        symbol TEXT,
        securityId INTEGER,
        fetched_at TEXT,
        expiry TEXT,
        last_price REAL,
        raw_json TEXT
    )
    """)
    conn.commit()
    return conn

db_conn = init_db()

# Load stocks list from CSV
def load_stocks(csv_path: str) -> List[Dict]:
    stocks = []
    if not os.path.exists(csv_path):
        raise FileNotFoundError(f"{csv_path} not found. Create a CSV with columns: securityId,symbol")
    with open(csv_path, newline='') as f:
        reader = csv.DictReader(f)
        for r in reader:
            if 'securityId' in r and 'symbol' in r:
                try:
                    sec = int(r['securityId'])
                except:
                    continue
                stocks.append({"securityId": sec, "symbol": r['symbol']})
    return stocks

# Low-level fetch with retries
def post_with_retries(url, payload, headers, timeout=REQUEST_TIMEOUT):
    backoff = 1
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            resp = requests.post(url, json=payload, headers=headers, timeout=timeout)
            resp.raise_for_status()
            return resp.json()
        except RequestException as e:
            if attempt == MAX_RETRIES:
                raise
            time.sleep(backoff)
            backoff *= RETRY_BACKOFF

# Fetch expiry list (used optionally)
def fetch_expiry_list(security_id: int) -> list:
    """Fetch available expiries for a given securityId (NSE F&O only)."""
    # Determine correct segment
    if security_id in [13, 25, 11536]:  # NIFTY, BANKNIFTY, FINNIFTY
        seg = "IDX_I"
    else:
        seg = "NSE_EQ"

    payload = {
        "UnderlyingScrip": security_id,
        "UnderlyingSeg": seg
    }

    try:
        resp = post_with_retries(EXPIRY_LIST_URL, payload, HEADERS)
        expiries = resp.get("data", [])
        if not expiries:
            print(f"[WARN] No expiries returned for {security_id}")
        return expiries
    except Exception as e:
        print(f"[ERROR] Expiry list fetch failed for {security_id}: {e}")
        return []


# Fetch option chain
def fetch_option_chain(security_id: int) -> dict:
    """Fetch latest option chain using nearest expiry per Dhan API v2 docs."""
    if security_id in [13, 25, 11536]:
        seg = "IDX_I"
    else:
        seg = "NSE_EQ"

    # get nearest expiry
    expiries = fetch_expiry_list(security_id)
    if not expiries:
        raise Exception(f"No expiries available for {security_id}")
    expiry = expiries[0]

    payload = {
        "UnderlyingScrip": security_id,
        "UnderlyingSeg": seg,
        "Expiry": expiry
    }

    print(f"[{datetime.utcnow().isoformat()}] Fetching {security_id} with expiry={expiry}")

    try:
        data = post_with_retries(OPTION_CHAIN_URL, payload, HEADERS)
        return data
    except Exception as e:
        if hasattr(e, "response") and e.response is not None:
            print(f"[ERROR] {security_id} -> {e.response.text}")
        else:
            print(f"[ERROR] {security_id} -> {traceback.format_exc()}")
        raise


# Save snapshot to DB
def save_snapshot(symbol: str, securityId: int, expiry: str, last_price: float, raw_json: Dict):
    cur = db_conn.cursor()
    cur.execute(
        "INSERT INTO option_snapshots (symbol, securityId, fetched_at, expiry, last_price, raw_json) VALUES (?, ?, ?, ?, ?, ?)",
        (symbol, securityId, datetime.utcnow().isoformat(), expiry or "", last_price or 0.0, json.dumps(raw_json))
    )
    db_conn.commit()

# Background polling loop
def poll_loop(stock_list: List[Dict]):
    i = 0
    n = len(stock_list)
    while True:
        try:
            stock = stock_list[i % n]
            securityId = stock["securityId"]
            symbol = stock["symbol"]
            # Fetch option chain (if you want expiry-specific logic, call expiry list & loop)
            try:
                oc = fetch_option_chain(securityId)
            except Exception as e:
                print(f"[{datetime.utcnow().isoformat()}] Error fetching {symbol} ({securityId}): {e}")
                time.sleep(RATE_LIMIT_SECONDS)
                i += 1
                continue


            # Extract some basic fields and store
            last_price = oc.get("data", {}).get("last_price", None)
            expiry = None
            if "data" in oc and "expiries" in oc["data"]:
                # some responses give expiries list
                expiries = oc["data"].get("expiries", [])
                expiry = expiries[0] if expiries else None

            save_snapshot(symbol, securityId, expiry, last_price, oc)
            print(f"[{datetime.utcnow().isoformat()}] Fetched {symbol} ({securityId}) last_price={last_price}")

            # Respect global rate limit
            time.sleep(RATE_LIMIT_SECONDS)
            i += 1
        except Exception as e:
            print("Unexpected error in poll_loop:", e)
            time.sleep(5)

# API Models
class SnapshotOut(BaseModel):
    id: int
    symbol: str
    securityId: int
    fetched_at: str
    expiry: str
    last_price: float
    raw_json: dict

# API endpoints
@app.get("/api/latest/{symbol}", response_model=SnapshotOut)
def get_latest(symbol: str):
    cur = db_conn.cursor()
    cur.execute("SELECT id, symbol, securityId, fetched_at, expiry, last_price, raw_json FROM option_snapshots WHERE symbol = ? ORDER BY id DESC LIMIT 1", (symbol,))
    row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail="No data for symbol")
    return {
        "id": row[0],
        "symbol": row[1],
        "securityId": row[2],
        "fetched_at": row[3],
        "expiry": row[4],
        "last_price": row[5],
        "raw_json": json.loads(row[6])
    }

@app.get("/api/history/{symbol}")
def get_history(symbol: str, limit: int = 200):
    cur = db_conn.cursor()
    cur.execute("SELECT id, symbol, securityId, fetched_at, expiry, last_price FROM option_snapshots WHERE symbol = ? ORDER BY id DESC LIMIT ?", (symbol, limit))
    rows = cur.fetchall()
    keys = ["id", "symbol", "securityId", "fetched_at", "expiry", "last_price"]
    return [dict(zip(keys, r)) for r in rows]

# Hourly backup function
def hourly_backup_and_git_push():
    try:
        os.makedirs(BACKUP_FOLDER, exist_ok=True)
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
        fname = f"backup_{ts}.csv"
        path = os.path.join(BACKUP_FOLDER, fname)

        # Dump DB to CSV (option_snapshots)
        cur = db_conn.cursor()
        cur.execute("SELECT id, symbol, securityId, fetched_at, expiry, last_price, raw_json FROM option_snapshots")
        rows = cur.fetchall()
        with open(path, "w", newline='', encoding='utf-8') as f:
            writer = csv.writer(f)
            writer.writerow(["id","symbol","securityId","fetched_at","expiry","last_price","raw_json"])
            for r in rows:
                writer.writerow(r)

        print(f"[{datetime.utcnow().isoformat()}] Created backup {path}")

        # If GitHub push is configured, commit & push
        if GITHUB_TOKEN and GITHUB_REPO:
            # Setup git config
            def run(cmd, check=True):
                return subprocess.run(cmd, shell=True, check=check, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

            # Init git repo in container if not exists
            if not os.path.exists(".git"):
                run("git init")
                run(f'git config user.email "{GIT_EMAIL}"')
                run(f'git config user.name "{GIT_USERNAME}"')
                # Add remote using token
                remote_url = f"https://{GITHUB_TOKEN}@github.com/{GITHUB_REPO}.git"
                run(f"git remote add origin {remote_url}", check=False)

            # Add file, commit, push
            run(f"git add {path}")
            run(f'git commit -m "Hourly backup {fname}" || echo "No changes to commit"')
            # Push to branch - use token remote
            push_cmd = f"git push origin HEAD:{GITHUB_BRANCH}"
            try:
                run(push_cmd)
                print(f"[{datetime.utcnow().isoformat()}] Pushed backup to github://{GITHUB_REPO}@{GITHUB_BRANCH}")
            except subprocess.CalledProcessError as e:
                print("Git push failed:", e.stderr.decode())
        else:
            print("GITHUB_TOKEN or GITHUB_REPO not configured; skipping git push.")
    except Exception as e:
        print("Backup error:", e)

# Start background worker and scheduler
def start_background_workers():
    # Load stocks
    stocks = load_stocks(STOCKS_CSV)
    if not stocks:
        raise RuntimeError("No stocks loaded from CSV. Please provide stocks.csv with columns securityId,symbol")

    # Start poll loop in separate thread
    t = Thread(target=poll_loop, args=(stocks,), daemon=True)
    t.start()
    print("Started poll loop thread for stocks:", [s['symbol'] for s in stocks])

    # Scheduler for hourly backups
    scheduler = BackgroundScheduler()
    # schedule at every hour (can adjust to minute if required)
    scheduler.add_job(hourly_backup_and_git_push, 'cron', minute=0)
    scheduler.start()
    print("Started hourly backup scheduler.")

# Run startup tasks
@app.on_event("startup")
def on_startup():
    print("Starting backend...")
    start_background_workers()

# Basic root
@app.get("/")
def root():
    return {"status": "ok", "note": "Option poller running. See /api/latest/{symbol} and /api/history/{symbol}"}
