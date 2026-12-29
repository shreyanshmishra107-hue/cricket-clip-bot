#!/usr/bin/env python3
"""
Willow + Crex Cricket Highlight Clip Bot
----------------------------------------
• Fetches live Willow MPD + ClearKey (Cricket only)
• Watches Crex for FOUR / SIX / WICKET
• Buffers stream → cuts 1080p clips → sends to Telegram
• Sends step-by-step status messages to Telegram

Env required:
  BOT_TOKEN, CHAT_ID, MATCHKEY

Optional:
  OFFSET, PRE, POST, KEEP, WILLOW_ID
"""

import os
import subprocess
import threading
import time
from pathlib import Path

import requests

# ── Config ──────────────────────────────────────────────────────────
WILLOW_URL = "https://json-v10.pages.dev/Data/events/cricket.json"
CREX_API   = "https://content.crickapi.com/commentary/v2/getBallFeeds"

BOT_TOKEN  = os.environ["BOT_TOKEN"]
CHAT_ID    = os.environ["CHAT_ID"]
MATCHKEY   = os.environ["MATCHKEY"]
WILLOW_ID  = os.getenv("WILLOW_ID")          # optional

OFFSET = float(os.getenv("OFFSET", "18"))
PRE    = float(os.getenv("PRE", "12"))
POST   = float(os.getenv("POST", "10"))
KEEP   = int(os.getenv("KEEP", "600"))
SEG_LEN = 8

BUF = Path("buffer")
BUF.mkdir(exist_ok=True)

HEADERS_CREX = {
    "content-type": "application/json",
    "origin": "https://crex.com",
    "referer": "https://crex.com/",
    "cc": "IN",
    "version": "96.0.0",
    "user-agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
    ),
}

FILTER_NAMES = [
    "highlights", "overs", "wickets", "sixes", "fours", "milestones",
    "firstInning", "secondInning", "thirdInning", "fourthInning",
]

KINDS = {
    "fours":   ("FOUR",   lambda b: b.startswith("4")),
    "sixes":   ("SIX",    lambda b: b.startswith("6")),
    "wickets": ("WICKET", lambda b: "w" in b and "wd" not in b),
}

# ── Helpers ─────────────────────────────────────────────────────────
def log(*a):
    print(time.strftime("%H:%M:%S"), *a, flush=True)

def tg(text: str):
    """Send status message to Telegram"""
    try:
        requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendMessage",
            data={"chat_id": CHAT_ID, "text": text, "disable_web_page_preview": True},
            timeout=15,
        )
    except Exception as e:
        log("tg failed:", e)

def get_json(url, **kw):
    r = requests.get(url, timeout=20, **kw)
    r.raise_for_status()
    return r.json()

def post_json(url, body, **kw):
    r = requests.post(url, json=body, timeout=15, **kw)
    r.raise_for_status()
    return r.json()

# ── Find Willow stream ──────────────────────────────────────────────
def find_willow_stream():
    data = get_json(WILLOW_URL)
    events = data.get("events") or []

    candidates = []
    for ev in events:
        if ev.get("cat") != "Cricket":
            continue
        if str(ev.get("status", "")).lower() != "live":
            continue
        if WILLOW_ID and str(ev.get("id")) != str(WILLOW_ID):
            continue

        for s in ev.get("streams") or []:
            title = (s.get("title") or "").upper()
            if "WILLOW" in title and s.get("type") == "mpd" and s.get("link") and s.get("api"):
                candidates.append((ev, s))

    if not candidates:
        raise RuntimeError("No live Cricket + Willow MPD found")

    ev, stream = candidates[0]
    mpd = stream["link"]
    api = stream["api"].strip()
    key = api.split(":")[-1] if ":" in api else api

    log(f"Willow: {ev.get('title')} (id={ev.get('id')})")
    return mpd, key, ev.get("title", "")

# ── Buffer / Recorder ───────────────────────────────────────────────
segments = []          # (start, end, path)
lock = threading.Lock()
ffmpeg_proc = None

def clean_old_segments(newest_end):
    with lock:
        while segments and segments[0][1] < newest_end - KEEP:
            old = segments.pop(0)
            old[2].unlink(missing_ok=True)

def record_loop(mpd, key):
    global ffmpeg_proc
    pattern = str(BUF / "%s.ts")

    cmd = [
        "ffmpeg", "-y", "-loglevel", "error",
        "-cenc_decryption_key", key,
        "-i", mpd,
        "-map", "0:v:0", "-map", "0:a:0?",
        "-c", "copy",
        "-f", "segment",
        "-segment_time", str(SEG_LEN),
        "-segment_format", "mpegts",
        "-reset_timestamps", "1",
        "-strftime", "1",
        pattern,
    ]

    while True:
        log("starting ffmpeg recorder…")
        try:
            ffmpeg_proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            known = set()
            while ffmpeg_proc.poll() is None:
                for p in sorted(BUF.glob("*.ts")):
                    if p in known:
                        continue
                    try:
                        start = float(p.stem)
                    except ValueError:
                        continue
                    end = start + SEG_LEN + 1
                    with lock:
                        segments.append((start, end, p))
                        segments.sort(key=lambda x: x[0])
                    known.add(p)
                    clean_old_segments(end)
                    log(f"segment {p.name} ({len(segments)} kept)")
                time.sleep(2)
        except Exception as e:
            log("recorder error:", e)
        finally:
            if ffmpeg_proc and ffmpeg_proc.poll() is None:
                ffmpeg_proc.terminate()
                try:
                    ffmpeg_proc.wait(timeout=5)
                except Exception:
                    ffmpeg_proc.kill()
        log("ffmpeg exited, restarting in 5s…")
        time.sleep(5)

def stop_recorder():
    global ffmpeg_proc
    if ffmpeg_proc and ffmpeg_proc.poll() is None:
        ffmpeg_proc.terminate()
        try:
            ffmpeg_proc.wait(timeout=4)
        except Exception:
            ffmpeg_proc.kill()

# ── Crex ────────────────────────────────────────────────────────────
def fetch_crex(kind, report=False):
    filters = dict.fromkeys(FILTER_NAMES, False)
    filters[kind] = True
    body = {"matchKey": MATCHKEY, "lastDocId": None, "filters": filters, "lang": "en"}
    data = post_json(CREX_API, body, headers=HEADERS_CREX)
    balls = [x for x in data if x.get("type") == "b"]
    matched = [x for x in balls if KINDS[kind][1](str(x.get("b", "")).lower())]
    if report:
        codes = sorted({str(x.get("b")) for x in balls})
        log(f"{kind}: {len(balls)} balls, {len(matched)} matched, codes={codes}")
    return matched

def parse_event_time(ball):
    t = ball.get("time") or ball.get("ts") or ball.get("timestamp")
    if t:
        try:
            t = float(t)
            if t > 1e12:
                t /= 1000
            return t
        except (TypeError, ValueError):
            pass
    return time.time()

# ── Cut + Upload ────────────────────────────────────────────────────
def cut(start, end, out: Path) -> bool:
    with lock:
        parts = [s for s in segments if s[1] > start and s[0] < end]
    if not parts:
        return False

    joined = out.with_suffix(".ts")
    with joined.open("wb") as f:
        for _, _, p in parts:
            f.write(p.read_bytes())

    ss = max(0.0, start - parts[0][0])
    dur = end - start

    cmd = [
        "ffmpeg", "-y", "-loglevel", "error",
        "-ss", f"{ss:.3f}",
        "-i", str(joined),
        "-t", f"{dur:.3f}",
        "-vf", "scale=-2:'min(1080,ih)'",          # 1080p
        "-c:v", "libx264", "-preset", "veryfast", "-crf", "23",
        "-c:a", "aac", "-b:a", "160k",
        "-movflags", "+faststart",
        str(out),
    ]
    try:
        subprocess.run(cmd, check=True, timeout=90)
        return True
    except Exception as e:
        log("cut failed:", e)
        return False
    finally:
        joined.unlink(missing_ok=True)

def send_video(path: Path, caption: str):
    with path.open("rb") as f:
        r = requests.post(
            f"https://api.telegram.org/bot{BOT_TOKEN}/sendVideo",
            data={"chat_id": CHAT_ID, "caption": caption, "supports_streaming": True},
            files={"video": f},
            timeout=120,
        )
    if not r.ok:
        raise RuntimeError(f"Telegram {r.status_code}: {r.text[:300]}")

# ── Main ────────────────────────────────────────────────────────────
def main():
    for p in BUF.iterdir():
        p.unlink(missing_ok=True)

    tg("🤖 Bot started\nLooking for live Willow stream…")

    try:
        mpd, key, title = find_willow_stream()
        tg(f"✅ Willow stream found\n{title}\nStarting recorder…")
    except Exception as e:
        tg(f"❌ Failed to find Willow stream:\n{e}")
        raise

    t = threading.Thread(target=record_loop, args=(mpd, key), daemon=True)
    t.start()

    tg("⏳ Waiting for first segments (≈12 s)…")
    time.sleep(12)

    with lock:
        segs = len(segments)
    tg(f"📼 Buffer ready — {segs} segments\nNow watching Crex for FOUR / SIX / WICKET…")

    seen = set()
    first_poll = True
    pending = []

    log(f"Watching Crex matchKey={MATCHKEY} | {title}")
    log(f"OFFSET={OFFSET} PRE={PRE} POST={POST} KEEP={KEEP}")

    try:
        while True:
            # Poll Crex
            try:
                events = []
                for kind, (label, _) in KINDS.items():
                    found = fetch_crex(kind, report=first_poll)
                    found = sorted(found, key=lambda x: x.get("id", 0))
                    if first_poll:
                        for x in found[:-1]:
                            seen.add(x.get("ball_db_id") or x.get("id"))
                    for x in found:
                        events.append((label, x))
                first_poll = False

                for label, x in sorted(events, key=lambda e: e[1].get("id", 0)):
                    bid = x.get("ball_db_id") or x.get("id")
                    if bid in seen:
                        continue
                    seen.add(bid)
                    ts = parse_event_time(x)
                    over = x.get("tsl") or x.get("c1") or ""
                    pending.append((label, ts, over))
                    log(f"queued {label} | {over}")
                    tg(f"🎯 Detected {label}\n{over}\nWaiting for video buffer…")
            except Exception as e:
                log("crex error:", e)
                tg(f"⚠️ Crex poll error:\n{e}")

            # Process pending
            now = time.time()
            for event in pending[:]:
                kind, ts, over = event
                start = ts + OFFSET - PRE
                end   = ts + OFFSET + POST

                with lock:
                    newest = segments[-1][1] if segments else 0

                if newest < end:
                    if now - ts > 120:
                        tg(f"⏰ Timeout – no video for {kind}\n{over}")
                        pending.remove(event)
                    continue

                pending.remove(event)
                out = BUF / f"clip_{int(ts)}.mp4"
                try:
                    tg(f"✂️ Cutting 1080p clip…\n{kind} | {over}")
                    if cut(start, end, out):
                        caption = f"{kind}\n{over}".strip()
                        tg(f"📤 Uploading {kind}…")
                        send_video(out, caption)
                        log(f"sent {kind} | {over}")
                        tg(f"✅ Sent {kind}\n{over}")
                    else:
                        tg(f"❌ No buffer data for {kind}\n{over}")
                except Exception as e:
                    log("clip error:", e)
                    tg(f"❌ Clip/upload failed:\n{e}")
                finally:
                    out.unlink(missing_ok=True)

            time.sleep(4)

    except KeyboardInterrupt:
        log("stopping…")
        tg("🛑 Bot stopped by user")
    finally:
        stop_recorder()

if __name__ == "__main__":
    main()
