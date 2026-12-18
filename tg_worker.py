#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TG Media Bot — download worker v3.1 (standard library + optional Telethon).

- Polls the bot queue (/api/worker), downloads YouTube videos (Invidious proxy
  streams) or HLS streams (LordFilm / LordSerial — direct CDN or via the bot's
  signed proxy) and uploads the WHOLE file to Telegram:
  * files <= 48 MB -> Telegram Bot API (sendVideo / sendAudio / sendDocument)
  * files >  48 MB -> MTProto upload (Telethon, bot token) up to 2 GB, one file

Speed (v3.1):
- HTTP downloads use parallel Range connections;
- HLS playlists are pulled by our own parallel segment downloader (video +
  default audio track), then remuxed with ffmpeg -c copy;
- MTProto upload pipelines concurrent SaveBigFilePart requests over one
  connection and reuses a saved session string (no re-auth every run).

Needed for big single-file uploads: TG_API_ID / TG_API_HASH (my.telegram.org).
Run:  python3 tg_worker.py [--drain]
"""
import concurrent.futures
import http.client
import json
import os
import random
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid

try:
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")
except Exception:
    pass

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
VERSION = "5.15"
# interkh CDN binds HLS tokens to the User-Agent that fetched the lordfilm embed (DESKTOP_UA in the app)
HLS_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"


class JobCanceled(Exception):
    """Raised when the app reports the job as canceled (via a status response)."""
    pass
BOT_API_LIMIT = 48 * 1024 * 1024        # Bot API path threshold
MT_PROTO_LIMIT = 2000 * 1024 * 1024     # Telegram MTProto upload limit (2 GB)


def _env_int(name, default, lo=1, hi=64):
    try:
        v = int(str(os.environ.get(name, "") or default).strip())
    except Exception:
        v = default
    return max(lo, min(hi, v))


DL_THREADS = _env_int("TG_DL_THREADS", 16, 1, 32)
UPLOAD_PARALLEL = _env_int("TG_UPLOAD_PARALLEL", 12, 1, 32)
UPLOAD_CONNS = _env_int("TG_UPLOAD_CONNS", 4, 1, 8)
UPLOAD_BENCH = _env_int("TG_UPLOAD_BENCH", 0, 0, 1)  # opt-in concurrency benchmark (tested: no gain over 4c/12p)
HLS_THREADS = _env_int("TG_HLS_THREADS", 32, 1, 64)


def log(*args):
    print(time.strftime("%H:%M:%S"), *args, flush=True)


def load_config():
    cfg = {
        "APP_URL": os.environ.get("APP_URL", "").rstrip("/"),
        "WORKER_SECRET": os.environ.get("WORKER_SECRET", ""),
        "BOT_TOKEN": os.environ.get("BOT_TOKEN", ""),
        "TG_API_ID": os.environ.get("TG_API_ID", ""),
        "TG_API_HASH": os.environ.get("TG_API_HASH", ""),
        "INVIDIOUS_API_URLS": os.environ.get("INVIDIOUS_API_URLS", "https://yt.chocolatemoo53.com,https://invidious.darkness.services"),
        "FFMPEG": os.environ.get("FFMPEG", "ffmpeg"),
        "FFPROBE": os.environ.get("FFPROBE", "ffprobe"),
    }
    path = os.path.join(BASE_DIR, "worker_config.json")
    if os.path.exists(path):
        try:
            with open(path, "r", encoding="utf-8") as f:
                data = json.load(f)
            for k in list(cfg):
                if data.get(k):
                    cfg[k] = str(data[k]).strip()
        except Exception as e:
            log("config error:", e)
    cfg["APP_URL"] = cfg["APP_URL"].rstrip("/")
    return cfg


CFG = load_config()


# ---------------------------------------------------------------------------
# App queue API
# ---------------------------------------------------------------------------

def app_api(action, payload=None, timeout=45):
    body = {"action": action}
    if payload:
        body.update(payload)
    req = urllib.request.Request(
        CFG["APP_URL"] + "/api/worker",
        data=json.dumps(body, ensure_ascii=False).encode("utf-8"),
        headers={
            "Content-Type": "application/json; charset=utf-8",
            "x-worker-secret": CFG["WORKER_SECRET"],
        },
        method="POST",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8") or "{}")
    except urllib.error.HTTPError as e:
        try:
            body_txt = e.read().decode("utf-8", "replace")[:200]
        except Exception:
            body_txt = ""
        raise RuntimeError(f"app_api {action}: HTTP {e.code} {body_txt}") from None


# ---------------------------------------------------------------------------
# Telegram helpers (Bot API for small files + status messages)
# ---------------------------------------------------------------------------

def esc(text):
    return (text or "").replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def tg_json(method, params, timeout=60):
    data = urllib.parse.urlencode({k: v for k, v in params.items() if v is not None}).encode("utf-8")
    req = urllib.request.Request(f"https://api.telegram.org/bot{CFG['BOT_TOKEN']}/{method}", data=data)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode("utf-8"))
        except Exception:
            return {"ok": False, "description": str(e)}
    except Exception as e:
        return {"ok": False, "description": str(e)}


_status_lock = threading.Lock()
_status_block_until = [0.0]


def set_status(job, text):
    mid = job.get("statusMessageId")
    if not mid:
        return
    if time.time() < _status_block_until[0]:
        return
    with _status_lock:
        if time.time() < _status_block_until[0]:
            return
        r = tg_json("editMessageText", {
            "chat_id": job["chatId"],
            "message_id": mid,
            "text": text[:4000],
            "parse_mode": "HTML",
        })
        if isinstance(r, dict) and not r.get("ok"):
            ra = (r.get("parameters") or {}).get("retry_after")
            if ra:
                try:
                    _status_block_until[0] = time.time() + float(ra)
                except Exception:
                    pass


_progress_last = {}
_progress_max = {}


def set_progress(job, pct, stage=""):
    """Pushes download/upload progress into the job record (visible in the Mini App queue).
    Throttled: at most one request per 4s per stage. Raises JobCanceled when the server
    says the job was canceled by the user."""
    jid = job.get("id")
    if not jid:
        return
    try:
        pct = int(max(0, min(100, pct)))
    except Exception:
        return
    prev_max = _progress_max.get(jid, 0)
    if pct < prev_max:
        pct = prev_max
    now = time.time()
    st = str(stage or "")[:40]
    last = _progress_last.get(jid)
    if last and now - last[0] < 4 and last[2] == st and pct < 100:
        return
    _progress_last[jid] = (now, pct, st)
    _progress_max[jid] = pct
    try:
        resp = app_api("status", {"id": jid, "status": "processing", "progress": pct, "stage": st})
    except Exception:
        return
    if isinstance(resp, dict) and resp.get("canceled"):
        raise JobCanceled("canceled")


def send_file_botapi(job, method, path, caption, field="video", mime="video/mp4", extra=None):
    boundary = "----tgworker" + uuid.uuid4().hex
    fields = {"chat_id": str(job["chatId"]), "caption": caption[:1024], "parse_mode": "HTML"}
    if extra:
        for k, v in extra.items():
            if v is not None:
                fields[k] = str(v)

    head = []
    for k, v in fields.items():
        head.append(
            f'--{boundary}\r\nContent-Disposition: form-data; name="{k}"\r\n\r\n{v}\r\n'.encode("utf-8")
        )
    fname = os.path.basename(path)
    head.append(
        (
            f'--{boundary}\r\nContent-Disposition: form-data; name="{field}"; filename="{fname}"\r\n'
            f"Content-Type: {mime}\r\n\r\n"
        ).encode("utf-8")
    )
    tail = f"\r\n--{boundary}--\r\n".encode("utf-8")
    with open(path, "rb") as f:
        content = f.read()
    body = b"".join(head) + content + tail

    req = urllib.request.Request(
        f"https://api.telegram.org/bot{CFG['BOT_TOKEN']}/{method}",
        data=body,
        headers={"Content-Type": f"multipart/form-data; boundary={boundary}"},
    )
    try:
        with urllib.request.urlopen(req, timeout=300) as r:
            return json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            return json.loads(e.read().decode("utf-8"))
        except Exception:
            return {"ok": False, "description": str(e)}
    except Exception as e:
        return {"ok": False, "description": str(e)}


# ---------------------------------------------------------------------------
# ffmpeg helpers
# ---------------------------------------------------------------------------

def _check_job_canceled(job):
    jid = job.get("id") if job else None
    if not jid:
        return False
    try:
        resp = app_api("status", {"id": jid, "status": "processing"})
    except Exception:
        return False
    return isinstance(resp, dict) and bool(resp.get("canceled"))


def run_ffmpeg(args, timeout=None, job=None):
    timeout = timeout or 3600
    cmd = [CFG["FFMPEG"], "-hide_banner", "-loglevel", "error", "-nostdin"] + args
    if job is None:
        p = subprocess.run(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=timeout,
        )
    else:
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            encoding="utf-8",
            errors="replace",
        )
        t0 = time.time()
        last_check = t0
        out_s = err_s = ""
        while True:
            try:
                out_s, err_s = proc.communicate(timeout=5)
                break
            except subprocess.TimeoutExpired:
                now = time.time()
                if now - t0 > timeout:
                    proc.kill()
                    try:
                        proc.communicate(timeout=5)
                    except Exception:
                        pass
                    raise RuntimeError("ffmpeg timeout")
                if now - last_check >= 8:
                    last_check = now
                    if _check_job_canceled(job):
                        proc.kill()
                        try:
                            proc.communicate(timeout=5)
                        except Exception:
                            pass
                        raise JobCanceled("canceled")
        p = subprocess.CompletedProcess(cmd, proc.returncode, out_s, err_s)
    if p.returncode != 0:
        raise RuntimeError((p.stderr or "").strip()[-500:] or f"ffmpeg exit {p.returncode}")


def ffprobe_json(path, args):
    try:
        p = subprocess.run(
            [CFG["FFPROBE"], "-v", "error"] + args + ["-of", "json", path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=120,
        )
        return json.loads(p.stdout or "{}")
    except Exception:
        return {}


def probe_duration(path):
    d = ffprobe_json(path, ["-show_entries", "format=duration"]).get("format", {}).get("duration")
    try:
        return float(d) if d else 0.0
    except Exception:
        return 0.0


def probe_dims(path):
    streams = ffprobe_json(path, ["-show_entries", "stream=codec_type,width,height"]).get("streams", [])
    for s in streams:
        if s.get("codec_type") == "video" and s.get("width") and s.get("height"):
            return int(s["width"]), int(s["height"])
    return 0, 0


# ---------------------------------------------------------------------------
# HTTP downloads (single stream + parallel ranges)
# ---------------------------------------------------------------------------

def http_download(url, dest, on_bytes=None, timeout=90):
    req = urllib.request.Request(url, headers={"User-Agent": HLS_UA})
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode("utf-8", "replace")[:160]
        except Exception:
            body = ""
        raise RuntimeError(f"HTTP {e.code} on {url.split('?')[0][:140]} ({e.reason}) {body}") from None
    with resp as r, open(dest, "wb") as f:
        total = int(r.headers.get("Content-Length") or 0)
        got = 0
        last = 0.0
        while True:
            chunk = r.read(262144)
            if not chunk:
                break
            f.write(chunk)
            got += len(chunk)
            if on_bytes and time.time() - last > 4:
                last = time.time()
                on_bytes(got, total)
    if got <= 0 or (total and got != total):
        raise RuntimeError(f"short read {got}/{total or '?'} on {url.split('?')[0][:120]}")
    return dest


class _NoRangeSupport(Exception):
    pass


def _range_download(url, dest, start, end, on_chunk=None, timeout=90, should_stop=None):
    req = urllib.request.Request(url, headers={"User-Agent": HLS_UA, "Range": f"bytes={start}-{end}"})
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        try:
            body = e.read().decode("utf-8", "replace")[:160]
        except Exception:
            body = ""
        raise RuntimeError(f"range {start}-{end}: HTTP {e.code} {body}") from None
    with resp as r:
        if r.status == 200:
            # server ignored Range and sends the whole file from byte 0 — never write that into a segment
            raise _NoRangeSupport("server ignored Range (HTTP 200)")
        if r.status != 206:
            raise RuntimeError(f"range {start}-{end}: HTTP {r.status}")
        cr = r.headers.get("Content-Range") or ""
        mm = re.match(r"bytes\s+(\d+)-(\d+)/(\d+|\*)", cr.strip())
        if not mm or int(mm.group(1)) != start or int(mm.group(2)) < end:
            raise _NoRangeSupport(f"bad Content-Range: {cr!r}")
        with open(dest, "r+b") as f:
            f.seek(start)
            remaining = end - start + 1
            while remaining > 0:
                if should_stop and should_stop():
                    raise RuntimeError("aborted")
                chunk = r.read(min(262144, remaining))
                if not chunk:
                    break
                f.write(chunk)
                if on_chunk:
                    on_chunk(len(chunk))
                remaining -= len(chunk)
            if remaining > 0:
                raise RuntimeError(f"short read {end - start + 1 - remaining}/{end - start + 1}")


def http_download_parallel(url, dest, size=None, on_bytes=None, threads=8):
    """Downloads a file with N parallel HTTP Range connections (much faster than one stream)."""
    if not size or size < 1 * 1024 * 1024 or threads <= 1:
        return http_download(url, dest, on_bytes)

    try:
        req = urllib.request.Request(url, headers={"User-Agent": HLS_UA, "Range": "bytes=0-1"})
        with urllib.request.urlopen(req, timeout=30) as r:
            status = r.status
            cr = r.headers.get("Content-Range") or ""
            mm = re.search(r"/(\d+)", cr)
            if mm:
                size = int(mm.group(1))
            if status != 206:
                raise RuntimeError("no range support")
    except Exception:
        return http_download(url, dest, on_bytes)

    with open(dest, "wb") as f:
        f.truncate(size)

    seg = ((size + threads - 1) // threads + 1048575) // 1048576 * 1048576
    ranges = []
    s = 0
    while s < size:
        ranges.append((s, min(size - 1, s + seg - 1)))
        s += seg

    lock = threading.Lock()
    last = [0.0]
    abort = threading.Event()
    counts = [0] * len(ranges)
    failures = [None] * len(ranges)
    no_range = []

    def add(i, n):
        report = None
        with lock:
            counts[i] += n
            now = time.time()
            if on_bytes and now - last[0] > 3:
                last[0] = now
                report = (min(sum(counts), size), size)
        if report:
            on_bytes(*report)  # outside the lock: never block other download threads on HTTP

    def worker(i):
        st, en = ranges[i]
        err = None
        for attempt in range(4):
            if abort.is_set():
                return
            with lock:
                counts[i] = 0  # retry starts the range over — don't double count progress
            try:
                _range_download(url, dest, st, en, on_chunk=lambda n: add(i, n), should_stop=abort.is_set)
                return
            except _NoRangeSupport as e:
                no_range.append(e)
                abort.set()
                return
            except JobCanceled:
                abort.set()
                raise
            except Exception as e:
                err = e
                if abort.is_set():
                    return
                if attempt < 3:
                    time.sleep(1 + attempt)
        failures[i] = err
        abort.set()

    with concurrent.futures.ThreadPoolExecutor(max_workers=len(ranges)) as ex:
        list(ex.map(worker, range(len(ranges))))

    if no_range:
        log("range not supported, falling back to single stream:", str(no_range[0])[:120])
        return http_download(url, dest, on_bytes)
    failed = [f"{ranges[i][0]}-{ranges[i][1]}: {failures[i]}" for i in range(len(ranges)) if failures[i]]
    if failed:
        # Parallel ranges can be refused (403 / resets) while a plain stream works — try it before giving up.
        log("range download failed, retrying as single stream:", failed[0][:200])
        return http_download(url, dest, on_bytes)
    if on_bytes:
        on_bytes(size, size)
    return dest


def _swap_url_host(url, host):
    u = urllib.parse.urlsplit(url)
    netloc = host
    try:
        if u.port:
            netloc = f"{host}:{u.port}"
    except ValueError:
        pass
    return urllib.parse.urlunsplit((u.scheme, netloc, u.path, u.query, u.fragment))


def invidious_mirror_urls(url):
    """Invidious' local proxy URLs also answer on its companion hosts (yt-comp1..6) -
    each with its own egress IP, so parallel chunks can spread across them."""
    try:
        u = urllib.parse.urlsplit(url)
        host = (u.hostname or "").lower()
        if host == "yt.chocolatemoo53.com":
            hosts = [host] + [f"yt-comp{i}.chocolatemoo53.com" for i in range(1, 7)]
            return [_swap_url_host(url, h) for h in hosts]
    except Exception:
        pass
    return [url]


def http_download_hosts(urls, dest, size=None, on_bytes=None, threads=16, chunk_size=4 * 1024 * 1024):
    """Parallel chunked HTTP Range download spread across mirror hosts.
    Unlike http_download_parallel (one big range per thread), chunks are pulled from a shared
    queue and retries rotate to another host, so a slow/broken mirror can't stall the file."""
    if isinstance(urls, str):
        urls = [urls]
    urls = [u for u in urls if u]
    if not urls:
        raise RuntimeError("no download urls")
    if threads <= 1 or (size and size < 2 * 1024 * 1024):
        return http_download(urls[0], dest, on_bytes)

    probe_err = None
    got_size = 0
    for u in urls:
        try:
            req = urllib.request.Request(u, headers={"User-Agent": HLS_UA, "Range": "bytes=0-1"})
            with urllib.request.urlopen(req, timeout=30) as r:
                cr = r.headers.get("Content-Range") or ""
                mm = re.search(r"/(\d+)", cr)
                if r.status == 206 and mm:
                    got_size = int(mm.group(1))
                    break
                probe_err = f"HTTP {r.status}"
        except Exception as e:
            probe_err = f"{type(e).__name__}: {str(e)[:80]}"
    if not got_size:
        if size and size > 0:
            log("multi-host probe failed, single stream:", str(probe_err)[:100])
            return http_download(urls[0], dest, on_bytes)
        raise RuntimeError(f"probe failed: {probe_err}")
    size = got_size

    with open(dest, "wb") as f:
        f.truncate(size)

    def make_chunks(cs):
        out = []
        s0 = 0
        while s0 < size:
            out.append((s0, min(size - 1, s0 + cs - 1)))
            s0 += cs
        return out

    chunks = make_chunks(chunk_size)
    workers = min(threads, len(chunks))
    if len(chunks) < threads:
        cs = max(262144, (size + threads - 1) // threads)
        chunks = make_chunks(cs)
        workers = min(threads, len(chunks))

    lock = threading.Lock()
    state = {"next": 0, "done": 0, "last": 0.0}
    abort = threading.Event()
    errors = []

    def report(force=False):
        if not on_bytes:
            return
        now = time.time()
        with lock:
            if not force and now - state["last"] < 3:
                return
            state["last"] = now
            done = min(state["done"], size)
        on_bytes(done, size)

    def run_worker():
        while not abort.is_set():
            with lock:
                idx = state["next"]
                if idx >= len(chunks):
                    return
                state["next"] = idx + 1
            st, en = chunks[idx]
            cur = st
            last_err = None
            hard_fails = 0
            rotations = 0
            while cur <= en and not abort.is_set():
                url = urls[(idx + rotations) % len(urls)]
                t_conn = time.time()
                moved = [0]
                need = en - cur + 1

                def on_chunk(n, _m=moved, _need=need, _t0=t_conn):
                    with lock:
                        _m[0] += n
                        state["done"] += n
                    report()
                    # A connection that bursts and then gets throttled to a crawl must not
                    # stall the tail: abort it and resume the rest of the 4 MB chunk elsewhere.
                    if time.time() - _t0 > 24 and _m[0] < _need:
                        raise RuntimeError("chunk slowed down, rotating host")

                try:
                    _range_download(
                        url, dest, cur, en,
                        on_chunk=on_chunk, timeout=22, should_stop=abort.is_set,
                    )
                    cur = en + 1
                    break
                except Exception as e:
                    if abort.is_set():
                        return
                    last_err = e
                    cur += moved[0]  # keep bytes already written, resume remaining range
                    if cur > en:
                        break
                    rotations += 1
                    if moved[0] <= 0:
                        hard_fails += 1
                    if hard_fails >= 8 or rotations > 12:
                        break
                    time.sleep(min(1.2, 0.2 + hard_fails * 0.2))
            if cur <= en:
                with lock:
                    errors.append(f"{st}-{en}: {str(last_err)[:160]}")
                abort.set()
                return

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futs = [pool.submit(run_worker) for _ in range(workers)]
        for fut in futs:
            fut.result()

    if errors:
        raise RuntimeError("multi-host range failed: " + errors[0])
    report(True)
    return dest


# ---------------------------------------------------------------------------
# HLS: parallel segment downloader (direct CDN)
# ---------------------------------------------------------------------------

def _http_get_text(url, timeout=40):
    req = urllib.request.Request(url, headers={"User-Agent": HLS_UA, "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return r.read().decode("utf-8", "replace")


def _m3u_attrs(line):
    attrs = {}
    if ":" not in line:
        return attrs
    rest = line.split(":", 1)[1]
    for m in re.finditer(r'([A-Z0-9-]+)=("([^"]*)"|[^,]*)', rest):
        attrs[m.group(1)] = m.group(3) if m.group(3) is not None else m.group(2)
    return attrs


def _parse_hls_master(text, base_url):
    lines = [l.strip() for l in text.splitlines()]
    variants = []
    audio_media = {}
    for i, line in enumerate(lines):
        if line.startswith("#EXT-X-MEDIA"):
            a = _m3u_attrs(line)
            if a.get("TYPE") == "AUDIO" and a.get("URI"):
                a["url"] = urllib.parse.urljoin(base_url, a["URI"])
                audio_media.setdefault(a.get("GROUP-ID") or "", []).append(a)
        elif line.startswith("#EXT-X-STREAM-INF"):
            a = _m3u_attrs(line)
            h = 0
            mm = re.search(r"RESOLUTION=\d+x(\d+)", line)
            if mm:
                h = int(mm.group(1))
            j = i + 1
            while j < len(lines) and (not lines[j] or lines[j].startswith("#")):
                j += 1
            if j < len(lines):
                variants.append({
                    "url": urllib.parse.urljoin(base_url, lines[j]),
                    "h": h,
                    "bw": int(a.get("BANDWIDTH") or 0),
                    "audio": a.get("AUDIO") or "",
                })
    return variants, audio_media


def _parse_media_playlist(text, base_url):
    """Returns {segments, init, duration} or None when the shape is unsupported
    (encryption, byte ranges, live playlist) — caller falls back to ffmpeg."""
    if "#EXT-X-ENDLIST" not in text:
        return None
    segs = []
    init = None
    dur = 0.0
    for raw in text.splitlines():
        line = raw.strip()
        if not line:
            continue
        if line.startswith("#EXT-X-MAP"):
            if "BYTERANGE=" in line:
                return None
            a = _m3u_attrs(line)
            if a.get("URI"):
                init = urllib.parse.urljoin(base_url, a["URI"])
        elif line.startswith("#EXT-X-KEY"):
            a = _m3u_attrs(line)
            if (a.get("METHOD") or "NONE") != "NONE":
                return None
        elif line.startswith("#EXT-X-BYTERANGE"):
            return None
        elif line.startswith("#EXTINF"):
            try:
                dur += float(line.split(":", 1)[1].split(",")[0])
            except Exception:
                pass
        elif not line.startswith("#"):
            segs.append(urllib.parse.urljoin(base_url, line))
    if not segs:
        return None
    return {"segments": segs, "init": init, "duration": dur}


_tls = threading.local()


def _drop_keepalive():
    conns = getattr(_tls, "conns", None)
    if conns:
        for k in list(conns):
            try:
                conns[k].close()
            except Exception:
                pass
        conns.clear()


def _http_get_keepalive(url, timeout=60):
    """GET with a per-thread persistent connection (HLS has hundreds of segments)."""
    u = urllib.parse.urlsplit(url)
    conns = getattr(_tls, "conns", None)
    if conns is None:
        conns = {}
        _tls.conns = conns
    c = conns.get(u.netloc)
    if c is None:
        if u.scheme == "https":
            c = http.client.HTTPSConnection(u.netloc, timeout=timeout)
        else:
            c = http.client.HTTPConnection(u.netloc, timeout=timeout)
        conns[u.netloc] = c
    path = u.path + ("?" + u.query if u.query else "")
    c.request("GET", path, headers={"User-Agent": HLS_UA, "Accept": "*/*", "Connection": "keep-alive"})
    r = c.getresponse()
    try:
        data = r.read()
        status = r.status
        clen = r.getheader("Content-Length")
    finally:
        if r.will_close:
            try:
                c.close()
            except Exception:
                pass
            conns.pop(u.netloc, None)
    return status, clen, data


def _download_segments(urls, workdir, prefix, threads=16, on_progress=None):
    paths = [os.path.join(workdir, f"{prefix}_{i:05d}.part") for i in range(len(urls))]
    state = {"done": 0, "last": 0.0}
    lock = threading.Lock()
    abort = threading.Event()

    def report_done():
        report = None
        with lock:
            state["done"] += 1
            now = time.time()
            if on_progress and (now - state["last"] > 2.5 or state["done"] == len(urls)):
                state["last"] = now
                report = (state["done"], len(urls))
        if report:
            try:
                on_progress(*report)  # outside the lock
            except JobCanceled:
                abort.set()
                raise

    def work(i):
        if abort.is_set():
            return
        url = urls[i]
        dest = paths[i]
        if os.path.exists(dest) and os.path.getsize(dest) > 0:
            # already fetched by a previous attempt — reuse
            report_done()
            return
        err = None
        # CDN / proxy hiccups (HTTP 410/502) are intermittent: retry the segment with backoff
        # before failing the whole playlist, so one unlucky segment doesn't abort 800 others.
        for attempt in range(7):
            if abort.is_set():
                return
            try:
                status, clen, data = _http_get_keepalive(url, timeout=45)
                if status != 200:
                    snippet = ""
                    try:
                        snippet = data[:120].decode("utf-8", "replace") if data else ""
                    except Exception:
                        pass
                    raise RuntimeError(f"HTTP {status} {snippet}".strip())
                expected = int(clen or 0)
                if not data or (expected and len(data) != expected):
                    raise RuntimeError(f"short segment {len(data)}/{expected}")
                tmp = dest + ".tmp"
                with open(tmp, "wb") as f:
                    f.write(data)
                os.replace(tmp, dest)
                report_done()
                return
            except JobCanceled:
                raise
            except Exception as e:
                err = e
                _drop_keepalive()
                if abort.is_set():
                    return
                if attempt < 6:
                    time.sleep(min(4.0, 0.4 * (2 ** attempt)) + random.uniform(0.0, 0.3))
        failure[0] = f"segment {i}: {err}"
        abort.set()

    failure = [None]
    with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, min(threads, len(urls)))) as ex:
        list(ex.map(work, range(len(urls))))
    if failure[0]:
        raise RuntimeError(failure[0])
    return paths


def _concat_parts(paths, out, init_path=None, keep=False):
    with open(out, "wb") as o:
        if init_path and os.path.exists(init_path):
            with open(init_path, "rb") as f:
                shutil.copyfileobj(f, o, 1024 * 1024)
            if not keep:
                try:
                    os.remove(init_path)
                except OSError:
                    pass
        for p in paths:
            with open(p, "rb") as f:
                shutil.copyfileobj(f, o, 1024 * 1024)
            if not keep:
                try:
                    os.remove(p)
                except OSError:
                    pass
    return out


def _cleanup_workdir_tmp(workdir, keep_parts=False):
    try:
        for name in os.listdir(workdir):
            is_part = name.endswith(".part") or name.endswith(".part.tmp")
            if (is_part and not keep_parts) or name.startswith("v_stream") or name.startswith("a_stream") \
                    or name == "master.m3u8" or name == "source.mp4":
                try:
                    os.remove(os.path.join(workdir, name))
                except OSError:
                    pass
    except OSError:
        pass


def _hls_pick_playlists(master_url, max_height, audio_index=None, audio_playlist_url=None, timeout=40):
    """Fetches the master + media playlists and picks the variant and audio track.
    audio_index: zero-based position in the master audio group (LordFilm voices).
    audio_playlist_url: explicit audio playlist overriding the master group (KinoPub aN.m3u8).
    Returns (pick, video_playlist, audio_playlist_or_None) or None when unsupported."""
    text = _http_get_text(master_url, timeout=timeout)
    if "#EXTM3U" not in text:
        raise RuntimeError("direct master is not an m3u8 playlist")
    variants, audio_media = _parse_hls_master(text, master_url)
    if variants:
        cands = [v for v in variants if not max_height or not v["h"] or v["h"] <= max_height]
        if not cands:
            # nothing <= requested cap: take the smallest available variant, never the biggest
            cands = [min(variants, key=lambda v: (v["h"] or 10 ** 9, v["bw"]))]

        def score(v):
            grp = audio_media.get(v["audio"] or "") or []
            ok_default = (not v["audio"]) or any(a.get("DEFAULT") == "YES" for a in grp)
            return (v["h"], 1 if ok_default else 0, v["bw"])

        pick = max(cands, key=score)
        v_url = pick["url"]
        v_pl = _parse_media_playlist(_http_get_text(v_url, timeout=timeout), v_url)
        if v_pl is None:
            return None
        a_pl = None
        if audio_playlist_url:
            a_pl = _parse_media_playlist(_http_get_text(audio_playlist_url, timeout=timeout), audio_playlist_url)
            if a_pl is None:
                return None
        elif pick["audio"]:
            grp = audio_media.get(pick["audio"]) or []
            if not grp:
                return None
            if audio_index is not None and 0 <= audio_index < len(grp):
                a = grp[audio_index]
            else:
                a = next((x for x in grp if x.get("DEFAULT") == "YES"), grp[0])
            a_pl = _parse_media_playlist(_http_get_text(a["url"], timeout=timeout), a["url"])
            if a_pl is None:
                return None
    else:
        v_pl = _parse_media_playlist(text, master_url)
        if v_pl is None:
            return None
        a_pl = None
        if audio_playlist_url:
            a_pl = _parse_media_playlist(_http_get_text(audio_playlist_url, timeout=timeout), audio_playlist_url)
            if a_pl is None:
                return None
        pick = {"h": 0}
    return pick, v_pl, a_pl


def _hls_parallel_direct(job, master_url, max_height, workdir, thread_plan=None):
    """Parallel HLS download: pick best variant <= max_height, pull the video
    playlist and the default audio playlist, download all segments with a
    thread pool, concat and remux with ffmpeg -c copy.

    Two attempts: first with HLS_THREADS, then with fewer threads after re-fetching
    the playlists (fresh CDN tokens). Segments finished by the first attempt
    are reused, only the missing ones are downloaded again.
    Returns output path, or None when the playlist shape is unsupported."""
    title = esc((job.get("title") or "")[:200])
    last_err = None
    audio_index = job.get("audioIndex")
    try:
        audio_index = int(audio_index) if audio_index is not None else None
    except Exception:
        audio_index = None
    audio_playlist_url = job.get("audioPlaylistUrl") or None
    plan = thread_plan or (HLS_THREADS, max(8, HLS_THREADS // 2))
    for attempt_idx, threads in enumerate(plan):
        try:
            parsed = _hls_pick_playlists(master_url, max_height, audio_index, audio_playlist_url)
            if parsed is None:
                return None
            pick, v_pl, a_pl = parsed
            qlabel = f" {pick['h']}p" if pick.get("h") else ""
            t0 = time.time()

            def prog_v(done, total):
                set_status(job, f"⬇️ Скачиваю поток{qlabel}: <b>{title}</b>… {int(done * 100 / total)}%")
                set_progress(job, 5 + int(done * 65 / max(1, total)), "video")

            if attempt_idx == 0:
                set_status(job, f"⬇️ Скачиваю поток{qlabel}: <b>{title}</b>…")
                set_progress(job, 3, "video")
            log(f"hls parallel: {len(v_pl['segments'])} video segments, threads={threads}, attempt={attempt_idx + 1}")
            v_paths = _download_segments(v_pl["segments"], workdir, "v", threads=threads, on_progress=prog_v)

            v_ext = ".mp4" if v_pl["init"] else ".ts"
            v_stream = os.path.join(workdir, "v_stream" + v_ext)
            v_init = None
            if v_pl["init"]:
                v_init = os.path.join(workdir, "v_init.part")
                http_download(v_pl["init"], v_init)
            # keep=True: parts stay on disk until the whole download succeeds,
            # so a retry only fetches what is still missing
            _concat_parts(v_paths, v_stream, v_init, keep=True)

            a_stream = None
            if a_pl:
                def prog_a(done, total):
                    set_status(job, f"⬇️ Аудиодорожка: <b>{title}</b>… {int(done * 100 / total)}%")
                    set_progress(job, 70 + int(done * 12 / max(1, total)), "audio")

                if attempt_idx == 0:
                    set_status(job, f"⬇️ Аудиодорожка: <b>{title}</b>…")
                a_threads = max(2, min(threads, 16))
                a_paths = _download_segments(a_pl["segments"], workdir, "a", threads=a_threads, on_progress=prog_a)
                a_ext = ".mp4" if a_pl["init"] else ".ts"
                a_stream = os.path.join(workdir, "a_stream" + a_ext)
                a_init = None
                if a_pl["init"]:
                    a_init = os.path.join(workdir, "a_init.part")
                    http_download(a_pl["init"], a_init)
                _concat_parts(a_paths, a_stream, a_init, keep=True)

            out = os.path.join(workdir, "source.mp4")
            set_status(job, f"🔗 Собираю видео: <b>{title}</b>…")
            set_progress(job, 84, "remux")
            if a_stream:
                run_ffmpeg(["-i", v_stream, "-i", a_stream, "-map", "0:v:0", "-map", "1:a:0",
                            "-c", "copy", "-movflags", "+faststart", "-y", out])
            else:
                run_ffmpeg(["-i", v_stream, "-c", "copy", "-movflags", "+faststart", "-y", out])
            if os.path.exists(out) and os.path.getsize(out) > 0:
                log(f"hls parallel done: {len(v_pl['segments'])} video segments, audio segments "
                    f"{len(a_pl['segments']) if a_pl else 0}, {os.path.getsize(out)} bytes in {time.time() - t0:.1f}s")
                return out
            return None
        except JobCanceled:
            raise
        except Exception as e:
            last_err = e
            log(f"hls parallel attempt {attempt_idx + 1} failed (threads={threads}):", repr(e)[:200])
            # drop stream files and source.mp4 but keep the .part segments for reuse
            _cleanup_workdir_tmp(workdir, keep_parts=True)
    raise RuntimeError(f"parallel: {last_err}")


def prepare_direct_master(direct_url, max_height, workdir, audio_index=None):
    """Download the master playlist straight from the CDN, filter variants by
    max_height and make all URIs absolute, so ffmpeg reads it directly."""
    text = _http_get_text(direct_url)
    if "#EXTM3U" not in text:
        raise RuntimeError("direct master is not an m3u8 playlist")

    lines = text.splitlines()
    # Pick the requested audio rendition: ffmpeg's HLS demuxer takes DEFAULT=YES.
    media = []
    for idx, ln in enumerate(lines):
        if re.match(r"^#EXT-X-MEDIA:", ln, re.I) and "TYPE=AUDIO" in ln.upper():
            nm = re.search(r'NAME="([^"]*)"', ln)
            num = re.search(r"(\d+)", nm.group(1)) if nm else None
            media.append((idx, int(num.group(1)) if num else None, "DEFAULT=YES" in ln.upper()))
    if media:
        chosen = 0
        if audio_index is not None and 0 <= audio_index < len(media):
            chosen = audio_index
        else:
            for pos, (_idx, _num, isdef) in enumerate(media):
                if isdef:
                    chosen = pos
                    break
        for pos, (idx, _num, _isdef) in enumerate(media):
            ln = lines[idx]
            want_def = "YES" if pos == chosen else "NO"
            if re.search(r"DEFAULT=(YES|NO)", ln, re.I):
                ln = re.sub(r"DEFAULT=(YES|NO)", f"DEFAULT={want_def}", ln, flags=re.I)
            else:
                ln = ln.replace("#EXT-X-MEDIA:", f"#EXT-X-MEDIA:DEFAULT={want_def},", 1)
            if pos == chosen:
                ln = re.sub(r"AUTOSELECT=(YES|NO)", "AUTOSELECT=YES", ln, flags=re.I)
            lines[idx] = ln
    # Parse variant blocks and keep the highest one <= max_height (or the smallest if none fits)
    stream_tags = []
    i = 0
    while i < len(lines):
        if re.match(r"^#EXT-X-STREAM-INF", lines[i], re.I):
            j = i + 1
            while j < len(lines) and (not lines[j].strip() or lines[j].strip().startswith("#")):
                j += 1
            uri = lines[j].strip() if j < len(lines) else ""
            mm = re.search(r"RESOLUTION=\d+x(\d+)", lines[i], re.I)
            h = int(mm.group(1)) if mm else 0
            stream_tags.append((i, j, h, uri))
            i = j + 1
            continue
        i += 1

    chosen_tags = set()
    if stream_tags:
        cands = [v for v in stream_tags if not (max_height and max_height > 0 and v[2] and v[2] > max_height)]
        if not cands:
            cands = [min(stream_tags, key=lambda v: (v[2] or 10 ** 9, v[0]))]
        best = max(cands, key=lambda v: (v[2] or 0, -v[0]))
        chosen_tags = {best[0]}

    chosen_uris = {v[1] for v in stream_tags if v[0] in chosen_tags}
    skip_idx = set()
    for (ti, uj, h, uri) in stream_tags:
        if ti in chosen_tags:
            continue
        skip_idx.add(ti)
        for k in range(ti + 1, min(uj + 1, len(lines))):
            skip_idx.add(k)

    out = []
    for idx, ln in enumerate(lines):
        if idx in skip_idx:
            continue
        if idx in chosen_uris:
            st = ln.strip()
            out.append(urllib.parse.urljoin(direct_url, st) if st else ln)
            continue
        if not stream_tags:
            st = ln.strip()
            if st and not st.startswith("#"):
                out.append(urllib.parse.urljoin(direct_url, st))
                continue
        out.append(re.sub(r'URI="([^"]+)"', lambda m: 'URI="' + urllib.parse.urljoin(direct_url, m.group(1)) + '"', ln))

    path = os.path.join(workdir, "master.m3u8")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(out))
    return path


def _hls_probe_direct(job, master_url, max_height):
    """Quick check whether the CDN serves our segments directly (token is UA-bound: HLS_UA).
    Total budget ~18s; returns True only if picked video + audio first segments answer 200."""
    deadline = time.time() + 18.0

    def remaining(cap=8.0):
        return min(cap, max(2.0, deadline - time.time()))

    try:
        if time.time() >= deadline:
            return False
        audio_index = job.get("audioIndex")
        try:
            audio_index = int(audio_index) if audio_index is not None else None
        except Exception:
            audio_index = None
        parsed = _hls_pick_playlists(
            master_url, max_height, audio_index, job.get("audioPlaylistUrl") or None, timeout=remaining(8.0)
        )
        if not parsed:
            return False
        pick, v_pl, a_pl = parsed
        v_segs = v_pl.get("segments") or []
        if not v_segs:
            return False
        checks = [v_segs[0], v_segs[len(v_segs) // 2]]
        if a_pl and a_pl.get("segments"):
            checks.append(a_pl["segments"][0])
        for seg_url in checks:
            if time.time() >= deadline:
                return False
            status, clen, data = _http_get_keepalive(seg_url, timeout=remaining(8.0))
            if status != 200 or not data:
                return False
        return True
    except Exception:
        return False
    finally:
        try:
            _drop_keepalive()
        except Exception:
            pass


def download_hls(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    set_status(job, f"⬇️ Скачиваю поток: <b>{esc((job.get('title') or '')[:150])}</b>…")

    proxy_url = job.get("url") or None
    direct_url = job.get("directUrl") or None
    mh = int(job.get("maxHeight") or 0)

    # Direct CDN first when a 3-request probe succeeds (0 traffic through the bot's Vercel proxy);
    # otherwise the proxy goes first and direct stays as a fallback. Parallel segment download
    # always precedes single-stream ffmpeg so a stalled ffmpeg can't pin the job at 3%.
    parallel_attempts = []
    ffmpeg_attempts = []
    direct_ok = False
    audio_idx = job.get("audioIndex")
    try:
        audio_idx = int(audio_idx) if audio_idx is not None else None
    except Exception:
        audio_idx = None
    if direct_url:
        set_progress(job, 1, "probe")
        direct_ok = _hls_probe_direct(job, direct_url, mh)
        log("hls direct probe:", "ok" if direct_ok else "failed")
    if direct_ok:
        parallel_attempts.append(("direct", direct_url, mh, None))
        ffmpeg_attempts.append(("direct", direct_url, mh))
    if proxy_url:
        parallel_attempts.append(("proxy", proxy_url, 0, (16, 8)))
        ffmpeg_attempts.append(("proxy", proxy_url, 0))
    if direct_url and not direct_ok:
        parallel_attempts.append(("direct", direct_url, mh, None))
        ffmpeg_attempts.append(("direct", direct_url, mh))

    last_err = None
    for round_idx in range(2):
        for kind, url, use_mh, plan in parallel_attempts:
            try:
                _cleanup_workdir_tmp(workdir)
                set_progress(job, 2, kind)
                res = _hls_parallel_direct(job, url, use_mh, workdir, thread_plan=plan)
                if res:
                    return res, False
            except JobCanceled:
                raise
            except Exception as e:
                last_err = e
                log(f"hls parallel via {kind} failed:", repr(e)[:220])
                _cleanup_workdir_tmp(workdir, keep_parts=True)
        for kind, url, use_mh in ffmpeg_attempts:
            try:
                _cleanup_workdir_tmp(workdir, keep_parts=True)
                set_progress(job, 2, "ffmpeg")
                if kind == "direct":
                    src = prepare_direct_master(url, use_mh, workdir, audio_index=audio_idx)
                else:
                    src = url
                run_ffmpeg(["-protocol_whitelist", "file,http,https,tcp,tls,crypto",
                            "-rw_timeout", "30000000", "-http_persistent", "0",
                            "-user_agent", HLS_UA,
                            "-i", src, "-c", "copy", "-movflags", "+faststart", "-y", out],
                           timeout=900, job=job)
                if os.path.exists(out) and os.path.getsize(out) > 0:
                    log("hls download via", kind, os.path.getsize(out), "bytes")
                    return out, False
            except JobCanceled:
                raise
            except Exception as e:
                last_err = e
                log(f"hls ffmpeg via {kind} failed:", repr(e)[:220])
        if round_idx == 0:
            log("hls retry round 2 after 3s:", repr(last_err)[:160])
            time.sleep(3)
    raise RuntimeError(f"hls: {last_err}")


# ---------------------------------------------------------------------------
# YouTube (Invidious)
# ---------------------------------------------------------------------------

def _inv_get_via_app(base, vid, local):
    resp = app_api("inv_get", {"base": base, "videoId": vid, "local": bool(local)}, timeout=35)
    if not resp or not resp.get("ok"):
        raise ConnectionError(f"Invidious(app): {str((resp or {}).get('error') or 'no response')[:140]}")
    data = resp.get("data")
    if not isinstance(data, dict) or not data:
        raise ConnectionError("Invidious(app): empty response")
    return data


def _inv_get(base, vid, local, timeout=10):
    q = "?local=true" if local else ""
    req = urllib.request.Request(
        f"{base}/api/v1/videos/{vid}{q}",
        headers={"User-Agent": HLS_UA, "Accept": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode("utf-8"))
    except Exception as e:
        code = getattr(e, "code", 0)
        log("invidious direct failed:", (f"HTTP {code}" if code else type(e).__name__), "-> via app proxy")
        return _inv_get_via_app(base, vid, local)


def _pi(v, default=0):
    try:
        return int(v)
    except Exception:
        return default


def _pick_inv_formats(data, want, base, max_bytes=None):
    adaptive = data.get("adaptiveFormats") or []

    def absolute(u):
        return u if u.startswith("http") else urllib.parse.urljoin(base + "/", u)

    auds = [f for f in adaptive if "audio" in (f.get("type") or "") and f.get("url")]
    if want == "mp3":
        mp4a = [f for f in auds if "mp4" in (f.get("type") or "")] or auds
        mp4a.sort(key=lambda f: _pi(f.get("bitrate")), reverse=True)
        if not mp4a:
            return True, None, None
        return True, None, {"url": absolute(mp4a[0]["url"]), "size": _pi(mp4a[0].get("clen")) or None}

    target_h = {"360": 360, "720": 720, "1080": 1080}.get(want, 720)
    vids = []
    for f in adaptive:
        t = f.get("type") or ""
        url = f.get("url")
        if "video" not in t or "mp4" not in t or not url:
            continue
        mm = re.match(r"(\d+)p", f.get("qualityLabel") or "")
        h = int(mm.group(1)) if mm else 0
        if not h:
            continue
        vids.append({
            "url": absolute(url),
            "h": h,
            "avc": "avc1" in t,
            "bitrate": _pi(f.get("bitrate")),
            "size": _pi(f.get("clen")) or None,
        })
    if not vids:
        return False, None, None
    vids = [v for v in vids if v["h"] <= target_h] or vids

    am = [f for f in auds if "mp4" in (f.get("type") or "")]
    am.sort(key=lambda f: _pi(f.get("bitrate")), reverse=True)
    pick_a = None
    if am:
        pick_a = {"url": absolute(am[0]["url"]), "size": _pi(am[0].get("clen")) or None}

    # Never pick a pair that cannot be sent as one Telegram file: fall down to a smaller variant.
    if max_bytes and pick_a and pick_a.get("size"):
        a_size = pick_a["size"]
        fit = [v for v in vids if not v.get("size") or v["size"] + a_size <= max_bytes]
        if not fit:
            smallest = min(vids, key=lambda v: v.get("size") or 10 ** 18)
            return False, {"too_big": True, "h": smallest["h"], "size": smallest.get("size")}, pick_a
        vids = fit

    # Height first, then codec preference (AVC plays everywhere), then bitrate.
    vids.sort(key=lambda v: (v["h"], v["avc"], v["bitrate"]), reverse=True)
    pick_v = vids[0]
    return False, pick_v, pick_a


def _range_probe(url, timeout=12):
    """Returns (ok, detail) where detail is the HTTP status or a short error."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": HLS_UA, "Range": "bytes=0-1023"})
        with urllib.request.urlopen(req, timeout=timeout) as r:
            r.read(32)
            return r.status in (200, 206), f"HTTP {r.status}"
    except urllib.error.HTTPError as e:
        return False, f"HTTP {e.code}"
    except Exception as e:
        return False, f"{type(e).__name__}: {str(e)[:60]}"


def _range_ok(url):
    return _range_probe(url)[0]


def ensure_ytdlp():
    """Imports yt-dlp, installing it into .pylibs on first use (like ensure_telethon)."""
    target = os.path.join(BASE_DIR, ".pylibs")
    if os.path.isdir(target) and target not in sys.path:
        sys.path.insert(0, target)
    try:
        import yt_dlp  # noqa: F401
        return True
    except Exception:
        pass
    os.makedirs(target, exist_ok=True)
    if target not in sys.path:
        sys.path.insert(0, target)
    try:
        log("installing yt-dlp into", target)
        p = subprocess.run(
            [sys.executable, "-m", "pip", "install", "--quiet", "--disable-pip-version-check",
             "--target", target, "yt-dlp"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=180,
        )
        log("pip yt-dlp rc:", p.returncode)
        import yt_dlp  # noqa: F401
        return True
    except Exception as e:
        log("yt-dlp install failed:", str(e)[:140])
        return False


def _ytdlp_extract(url):
    if not ensure_ytdlp():
        return None
    import yt_dlp  # type: ignore
    try:
        opts = {
            "quiet": True,
            "no_warnings": True,
            "skip_download": True,
            "noplaylist": True,
            "socket_timeout": 30,
            "extractor_args": {
                "youtube": {"player_client": ["android_vr", "tv", "ios", "mweb", "web_embedded", "web_safari"]}
            },
        }
        with yt_dlp.YoutubeDL(opts) as ydl:
            return ydl.extract_info(url, download=False)
    except Exception as e:
        log("yt-dlp extract failed:", str(e)[:160])
        return None


def _quick_range_probe(url, timeout=7):
    try:
        req = urllib.request.Request(url, headers={"User-Agent": HLS_UA, "Range": "bytes=0-65535"})
        t0 = time.time()
        with urllib.request.urlopen(req, timeout=timeout) as r:
            data = r.read(65536)
            return r.status in (200, 206) and len(data) > 0 and (time.time() - t0) < 6.0
    except Exception:
        return False


def resolve_youtube_ytdlp(job):
    """Primary YouTube resolver (yt-dlp); falls back to Invidious when unavailable."""
    vid = job.get("videoId") or ""
    if not re.match(r"^[A-Za-z0-9_-]{11}$", vid):
        return None
    want = str(job.get("quality") or "720")
    data = _ytdlp_extract(f"https://www.youtube.com/watch?v={vid}")
    if not data or data.get("_type") == "playlist":
        return None
    formats = data.get("formats") or []
    title = data.get("title")
    if want == "mp3":
        auds = [f for f in formats if f.get("acodec") not in (None, "none") and f.get("vcodec") in (None, "none") and f.get("url")]
        mp4a = [f for f in auds if "mp4" in (f.get("ext") or "")] or auds
        mp4a.sort(key=lambda f: _pi(f.get("abr")) or _pi(f.get("tbr")), reverse=True)
        if not mp4a:
            return None
        a = mp4a[0]
        if not _quick_range_probe(a["url"]):
            return None
        return {
            "audio_only": True,
            "title": title,
            "audio_url": a["url"],
            "audio_size": _pi(a.get("filesize")) or _pi(a.get("filesize_approx")) or None,
        }
    target_h = {"360": 360, "720": 720, "1080": 1080}.get(want, 720)
    vids = [f for f in formats if f.get("vcodec") not in (None, "none") and f.get("url") and "mp4" in (f.get("ext") or "")]
    cands = [f for f in vids if _pi(f.get("height")) and _pi(f.get("height")) <= target_h]
    if not cands:
        cands = [f for f in vids if _pi(f.get("height"))]
    if not cands:
        return None
    best_h = max(_pi(f.get("height")) for f in cands)
    top = [f for f in cands if _pi(f.get("height")) == best_h]
    top.sort(key=lambda f: (0 if "avc1" in (f.get("vcodec") or "") else 1, -(_pi(f.get("tbr")) or _pi(f.get("bitrate")) or 0)))
    v = top[0]
    v_size = _pi(v.get("filesize")) or _pi(v.get("filesize_approx")) or None
    auds = [f for f in formats if f.get("acodec") not in (None, "none") and f.get("vcodec") in (None, "none") and f.get("url")]
    if not auds:
        return None
    mp4a = [f for f in auds if "mp4" in (f.get("ext") or "")] or auds
    mp4a.sort(key=lambda f: _pi(f.get("abr")) or _pi(f.get("tbr")), reverse=True)
    a = mp4a[0]
    a_size = _pi(a.get("filesize")) or _pi(a.get("filesize_approx")) or None
    if v_size and a_size and v_size + a_size > MT_PROTO_LIMIT:
        raise RuntimeError(
            f"видео {want}p ({max(1, (v_size + a_size) // 1048576)} МБ) больше лимита Telegram 2 ГБ — выбери качество пониже"
        )
    if not _quick_range_probe(v["url"]) or not _quick_range_probe(a["url"]):
        log("yt-dlp urls failed quick probe, trying Invidious")
        return None
    log("yt-dlp picked", _pi(v.get("height")), "p, vsize", v_size, "asize", a_size)
    return {
        "audio_only": False,
        "title": title,
        "height": _pi(v.get("height")),
        "video_url": v["url"],
        "video_size": v_size,
        "audio_url": a["url"],
        "audio_size": a_size,
    }


def resolve_youtube(job, allow_direct=True):
    try:
        yt = resolve_youtube_ytdlp(job)
        if yt:
            log("resolved via yt-dlp:", (yt.get("height") or "audio"), (yt.get("title") or "")[:60])
            return yt
    except RuntimeError:
        raise
    except Exception as e:
        log("yt-dlp resolve failed:", str(e)[:140])
    bases = [b.strip().rstrip("/") for b in CFG["INVIDIOUS_API_URLS"].split(",") if b.strip()]
    for extra in ("https://yt.chocolatemoo53.com", "https://invidious.darkness.services"):
        if extra not in bases:
            bases.append(extra)
    vid = job.get("videoId") or ""
    want = str(job.get("quality") or "720")
    last_err = None

    for base in bases:
        if base != bases[0]:
            log("trying invidious base:", base)
        try:
            path_vid = urllib.parse.quote(str(vid), safe="")
            local_data = _inv_get(base, path_vid, True, timeout=(10 if base == bases[0] else 5))
            if not local_data or local_data.get("error"):
                last_err = (local_data or {}).get("error") or "empty response"
                continue
            audio_only, pv, pa = _pick_inv_formats(local_data, want, base, MT_PROTO_LIMIT if want != "mp3" else None)
            if audio_only:
                if not pa:
                    last_err = "no audio"
                    continue
                return {
                    "audio_only": True,
                    "title": local_data.get("title"),
                    "audio_url": pa["url"],
                    "audio_size": pa.get("size"),
                }
            if not pv or not pa:
                last_err = "no formats"
                continue
            if pv.get("too_big"):
                raise RuntimeError(
                    f"видео {want}p ({max(1, (pv.get('size') or 0) // 1048576)} МБ + аудио) больше лимита Telegram 2 ГБ — выбери качество пониже"
                )

            v_url, a_url = pv["url"], pa["url"]
            v_size, a_size = pv.get("size"), pa.get("size")

            # Invidious "non-local" response points at googlevideo CDN directly.
            # Use it only if BOTH video and audio URLs answer Range from this runner;
            # otherwise stay on the Invidious host (local) URLs for both.
            if allow_direct and base == bases[0]:
                try:
                    direct_data = _inv_get(base, path_vid, False)
                    _, dv, da = _pick_inv_formats(direct_data, want, base, MT_PROTO_LIMIT if want != "mp3" else None)
                    if dv and da and not dv.get("too_big"):
                        ok_v, det_v = _range_probe(dv["url"])
                        ok_a, det_a = _range_probe(da["url"])
                        if ok_v and ok_a:
                            v_url, a_url = dv["url"], da["url"]
                            v_size = dv.get("size") or v_size
                            a_size = da.get("size") or a_size
                            log("using direct googlevideo urls")
                        else:
                            log("direct probe failed (video:", det_v, ", audio:", det_a, ") -> using invidious local")
                    else:
                        log("direct formats unavailable:", bool(dv), bool(da), "too_big" if dv else "")
                except Exception as e:
                    log("direct url probe failed:", str(e)[:140])

            return {
                "audio_only": False,
                "title": local_data.get("title"),
                "height": pv["h"],
                "video_url": v_url,
                "video_size": v_size,
                "audio_url": a_url,
                "audio_size": a_size,
            }
        except RuntimeError:
            raise
        except Exception as e:
            last_err = f"{type(e).__name__}: {str(e)[:180]}"
    raise RuntimeError(f"Invidious: {last_err}")


def download_youtube(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    vpath = os.path.join(workdir, "video.mp4")
    apath = os.path.join(workdir, "audio.m4a")
    last_err = None
    video_done = False
    audio_done = False
    for attempt in range(3):
        set_status(job, f"🔎 Ищу поток: <b>{esc((job.get('title') or '')[:150])}</b>…")
        try:
            info = resolve_youtube(job, allow_direct=(attempt == 0))

            if info.get("audio_only"):
                set_progress(job, 3, "audio")
                http_download_hosts(
                    invidious_mirror_urls(info["audio_url"]), apath, info.get("audio_size"),
                    lambda g, t: set_status(job, f"⬇️ Аудио… {g // 1048576} МБ"),
                    threads=6,
                )
                if os.path.getsize(apath) <= 0:
                    raise RuntimeError("пустой аудиофайл")
                return apath, True

            t0 = time.time()
            v_size = info.get("video_size")
            v_ready = bool(video_done and v_size and os.path.exists(vpath) and os.path.getsize(vpath) == v_size)
            if not v_ready:
                video_done = False
                set_status(job, f"⬇️ Скачиваю видео ({info.get('height', '?')}p)…")
                set_progress(job, 3, "video")
                def v_prog(g, t2, _vsize=v_size):
                    total = t2 or _vsize or 0
                    set_status(job, f"⬇️ Видео… {g // 1048576} МБ" + (f" / {total // 1048576} МБ" if total else ""))
                    if total > 0:
                        set_progress(job, 5 + int(g * 65 / total), "video")

                v_urls = invidious_mirror_urls(info["video_url"])
                if len(v_urls) > 1:
                    log(f"video download via {len(v_urls)} invidious hosts, threads=16")
                http_download_hosts(v_urls, vpath, v_size, v_prog, threads=16)
                video_done = True
                log(f"video downloaded in {time.time() - t0:.1f}s", os.path.getsize(vpath), "bytes")
            else:
                log("video already downloaded in a previous attempt, reusing")
            set_status(job, "⬇️ Скачиваю аудиодорожку…")
            a_size = info.get("audio_size")
            a_ready = bool(audio_done and a_size and os.path.exists(apath) and os.path.getsize(apath) == a_size)
            if not a_ready:
                audio_done = False
                set_progress(job, 70, "audio")

                def a_prog(g, t2, _asize=a_size):
                    set_status(job, f"⬇️ Аудио… {g // 1048576} МБ")
                    total = t2 or _asize or 0
                    if total > 0:
                        set_progress(job, 70 + int(g * 12 / total), "audio")

                t_a = time.time()
                log("audio source host:", urllib.parse.urlsplit(info["audio_url"]).netloc, "size", a_size)
                http_download_hosts(invidious_mirror_urls(info["audio_url"]), apath, a_size, a_prog, threads=8)
                log(f"audio downloaded in {time.time() - t_a:.1f}s", os.path.getsize(apath), "bytes")
                audio_done = True
            set_status(job, "🔗 Собираю видео…")
            set_progress(job, 84, "remux")
            run_ffmpeg(["-i", vpath, "-i", apath, "-c", "copy", "-movflags", "+faststart", "-y", out])
            return out, False
        except JobCanceled:
            raise
        except RuntimeError as e:
            last_err = e
            log(f"youtube attempt {attempt + 1} failed:", repr(e)[:220])
            if str(e).startswith("видео ") and "лимита Telegram" in str(e):
                raise  # fatal: retrying won't make the file smaller
            if attempt < 2:
                time.sleep(2)
        except Exception as e:
            last_err = e
            log(f"youtube attempt {attempt + 1} failed:", repr(e)[:220])
            if attempt < 2:
                time.sleep(2)
    raise RuntimeError(f"youtube: {last_err}")


def download_direct(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    set_status(job, f"⬇️ Скачиваю файл: <b>{esc(job.get('title'))}</b>…")
    set_progress(job, 3, "direct")

    def on_prog(g, t):
        set_status(job, f"⬇️ Скачано {g // 1048576} МБ")
        if t and t > 0:
            set_progress(job, 5 + int(g * 78 / t), "direct")
        else:
            # unknown Content-Length: keep an indeterminate-ish value instead of jumping to 100%
            set_progress(job, 30, "direct")

    http_download(job["url"], out, on_prog)
    return out, False


# ---------------------------------------------------------------------------
# Upload: whole file (Bot API for <=48 MB, MTProto/Telethon for bigger)
# ---------------------------------------------------------------------------

def tg_caption(title):
    return f"<b>{esc((title or '')[:900])}</b>"


def ensure_telethon():
    """Import telethon, installing it into a local target dir if missing
    (GitHub runner Python is PEP 668 externally-managed, so use --target)."""
    try:
        import telethon  # noqa: F401
        return
    except ImportError:
        pass
    target = os.path.join(BASE_DIR, ".pylibs")
    os.makedirs(target, exist_ok=True)
    if target not in sys.path:
        sys.path.insert(0, target)
    try:
        import telethon  # noqa: F401
        return
    except ImportError:
        log("installing telethon into", target)
        p = subprocess.run(
            [sys.executable, "-m", "pip", "install", "--quiet", "--disable-pip-version-check",
             "--target", target, "telethon"],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=240,
        )
        log("pip rc:", p.returncode, (p.stdout or "").strip()[-200:])
        if p.returncode != 0:
            raise RuntimeError(f"pip install telethon failed: {(p.stdout or '')[-200:]}")


def upload_mtproto(job, path, audio_only, title):
    """Upload the whole file via MTProto (Telethon + bot token), up to 2 GB.

    v3.2: concurrent SaveBigFilePart requests pipelined over one connection,
    session string cached in Redis (dl:tg:session) so there is no re-auth per
    run; FloodWait-aware retries, part result checks, clean task shutdown."""
    ensure_telethon()
    from telethon import TelegramClient, errors as tg_errors
    from telethon.sessions import StringSession
    from telethon.tl.functions.upload import SaveBigFilePartRequest, SaveFilePartRequest
    from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeVideo, InputFile, InputFileBig
    import asyncio

    try:
        api_id = int(str(CFG["TG_API_ID"]).strip())
        api_hash = str(CFG["TG_API_HASH"]).strip()
    except Exception:
        raise RuntimeError("не заданы TG_API_ID / TG_API_HASH (my.telegram.org) для больших файлов")

    size = os.path.getsize(path)
    duration = int(probe_duration(path) or 0)
    width, height = (0, 0) if audio_only else probe_dims(path)
    if not audio_only and (width <= 0 or height <= 0):
        width, height = 1280, 720
    caption = tg_caption(title)

    part_size = 512 * 1024
    parts = (size + part_size - 1) // part_size
    is_big = size > 10 * 1024 * 1024
    file_id = random.randrange(1, 2 ** 63)
    fname = "audio.m4a" if audio_only else "video.mp4"

    saved_session = ""
    try:
        saved_session = str((app_api("tgget") or {}).get("session") or "")
    except Exception as e:
        log("tgget failed:", str(e)[:140])

    def make_client(sess):
        return TelegramClient(sess, api_id, api_hash, connection_retries=5, retry_delay=2)

    async def start_fresh(client):
        try:
            await client.start(bot_token=CFG["BOT_TOKEN"])
        except tg_errors.FloodWaitError as e:
            wait = int(getattr(e, "seconds", 10)) + 5
            log("auth flood wait, sleeping", wait, "s")
            await asyncio.sleep(wait)
            await client.start(bot_token=CFG["BOT_TOKEN"])

    async def run():
        client = None
        extra_clients = []
        try:
            if saved_session:
                try:
                    client = make_client(StringSession(saved_session))
                except Exception as e:
                    log("bad saved session, ignoring:", repr(e)[:120])
                    client = None
            need_save = False
            if client is None:
                client = make_client(StringSession())
                await start_fresh(client)
                need_save = True
            else:
                await client.connect()
                ok = False
                try:
                    ok = (await client.get_me()) is not None
                except tg_errors.AuthKeyError:
                    ok = False
                except Exception as e:
                    # network hiccup etc. — don't burn a login, let the upload try
                    log("session check failed non-auth:", type(e).__name__, str(e)[:120])
                    ok = True
                if not ok:
                    try:
                        await client.disconnect()
                    except Exception:
                        pass
                    client = make_client(StringSession())
                    await start_fresh(client)
                    need_save = True

            sess_str = client.session.save()
            if need_save:
                try:
                    await asyncio.to_thread(app_api, "tgset", {"session": sess_str})
                    log("tg session saved")
                except Exception as e:
                    log("tgset failed:", str(e)[:140])

            # Extra connections on the same saved session: Telegram allows several
            # parallel connections per auth key (official clients upload this way).
            want_conns = UPLOAD_CONNS
            if UPLOAD_BENCH and size >= 100 * 1024 * 1024:
                want_conns = max(want_conns, 6)  # benchmark only: probe 6 connections
            if want_conns > 1:
                for _ in range(want_conns - 1):
                    c = None
                    try:
                        c = make_client(StringSession(sess_str))
                        await asyncio.wait_for(c.connect(), timeout=20)
                        extra_clients.append(c)
                        await asyncio.sleep(0.15)
                    except Exception as e:
                        log("extra upload conn failed:", type(e).__name__, str(e)[:90])
                        if c is not None:
                            try:
                                await c.disconnect()
                            except Exception:
                                pass
            conns = [client] + extra_clients
            log(f"upload connections: {len(conns)}")

            state = {"done": 0}
            abort = asyncio.Event()

            async def progress():
                while state["done"] < size:
                    await asyncio.sleep(2.5)
                    pct = min(99, int(state["done"] * 100 / size)) if size else 0
                    await asyncio.to_thread(
                        set_status, job,
                        f"⬆️ Отправляю в Telegram… {pct}% ({state['done'] // 1048576}/{max(1, size // 1048576)} МБ)",
                    )
                    try:
                        await asyncio.to_thread(set_progress, job, 85 + int(pct * 14 / 100), "upload")
                    except JobCanceled:
                        state["canceled"] = True
                        abort.set()
                        return

            def make_uploader(conn, part_queue, fid, total_parts, big_flag, stop_ev, on_done, errs, quiet=False):
                async def uploader():
                    f = open(path, "rb")
                    try:
                        while not stop_ev.is_set():
                            try:
                                idx = part_queue.get_nowait()
                            except asyncio.QueueEmpty:
                                return
                            f.seek(idx * part_size)
                            data = f.read(part_size)
                            ok = False
                            attempt = 0
                            floods = 0
                            while attempt < 4 and floods < 4 and not stop_ev.is_set():
                                try:
                                    if big_flag:
                                        res = await conn(SaveBigFilePartRequest(fid, idx, total_parts, data))
                                    else:
                                        res = await conn(SaveFilePartRequest(fid, idx, data))
                                    if not res:
                                        raise RuntimeError("part rejected by server")
                                    on_done(len(data))
                                    ok = True
                                    break
                                except tg_errors.FloodWaitError as e:
                                    floods += 1
                                    wait = min(int(getattr(e, "seconds", 5)) + 1, 180)
                                    log("part", idx, "flood wait", wait)
                                    await asyncio.sleep(wait)
                                except Exception as e:
                                    attempt += 1
                                    if not quiet:
                                        log("part", idx, "retry:", type(e).__name__, str(e)[:110])
                                    if conn is not client and not conn.is_connected():
                                        try:
                                            await conn.connect()
                                            log("upload conn reconnected")
                                        except Exception as re:
                                            log("upload conn reconnect failed:", str(re)[:100])
                                    if attempt < 4:
                                        await asyncio.sleep(1 + attempt)
                            if not ok:
                                errs.append(idx)
                                stop_ev.set()
                                return
                    finally:
                        f.close()
                return uploader

            async def bench_upload(conns_subset, n_tasks, label):
                bench_parts = min(64, max(1, parts))
                fid_b = random.randrange(1, 2 ** 63)
                stop_b = asyncio.Event()
                errs_b = []
                done_b = [0]
                q_b = asyncio.Queue()
                for i in range(bench_parts):
                    q_b.put_nowait(i)

                def on_b(n):
                    done_b[0] += n

                tb = time.time()
                tasks_b = [
                    asyncio.create_task(
                        make_uploader(conns_subset[i % len(conns_subset)], q_b, fid_b, bench_parts, True,
                                      stop_b, on_b, errs_b, quiet=True)()
                    )
                    for i in range(min(n_tasks, bench_parts))
                ]
                try:
                    await asyncio.wait_for(asyncio.gather(*tasks_b), timeout=25)
                except (asyncio.TimeoutError, TimeoutError):
                    stop_b.set()
                    for t in tasks_b:
                        if not t.done():
                            t.cancel()
                    await asyncio.gather(*tasks_b, return_exceptions=True)
                    dt = max(0.05, time.time() - tb)
                    log(f"upload bench {label}: TIMEOUT {dt:.1f}s ({done_b[0] // 1048576} MB)")
                    return 0.0
                dt = max(0.05, time.time() - tb)
                if errs_b or done_b[0] <= 0:
                    log(f"upload bench {label}: FAILED ({len(errs_b)} errs) in {dt:.1f}s")
                    return 0.0
                mbps = done_b[0] / 1048576 / dt
                log(f"upload bench {label}: {mbps:.1f} MB/s ({done_b[0] // 1048576} MB in {dt:.1f}s)")
                return mbps

            chosen_conns = len(conns)
            chosen_parallel = max(UPLOAD_PARALLEL, len(conns))
            if UPLOAD_BENCH and size >= 100 * 1024 * 1024 and len(conns) >= 2:
                candidates = [(4, 12), (6, 18), (6, 24)]
                seen = set()
                best_score = -1.0
                best_pair = (chosen_conns, chosen_parallel)
                for c, p in candidates:
                    c = min(c, len(conns))
                    p = min(p, 64)
                    key = (c, p)
                    if c < 1 or key in seen:
                        continue
                    seen.add(key)
                    score = await bench_upload(conns[:c], p, f"{c}c/{p}p")
                    if score > best_score:
                        best_score = score
                        best_pair = (c, p)
                    await asyncio.sleep(0.25)
                chosen_conns, chosen_parallel = best_pair
                log(f"upload chooses: {chosen_conns} conns, {chosen_parallel} parallel (bench {best_score:.1f} MB/s)")

            q = asyncio.Queue()
            for i in range(parts):
                q.put_nowait(i)
            errors_list = []

            def on_real_done(n):
                state["done"] += n

            t0 = time.time()
            pt = asyncio.create_task(progress())
            n_tasks = max(1, min(chosen_parallel, parts))
            use_conns = conns[:max(1, min(chosen_conns, len(conns)))]
            tasks = [
                asyncio.create_task(
                    make_uploader(use_conns[i % len(use_conns)], q, file_id, parts, is_big,
                                  abort, on_real_done, errors_list)()
                )
                for i in range(n_tasks)
            ]
            try:
                await asyncio.gather(*tasks)
            finally:
                pt.cancel()
                for t in tasks:
                    if not t.done():
                        t.cancel()
                await asyncio.gather(pt, *tasks, return_exceptions=True)

            if state.get("canceled"):
                raise JobCanceled("canceled")
            if errors_list:
                raise RuntimeError(f"upload parts failed: {errors_list[:5]} of {parts}")
            log(f"mtproto parts uploaded in {time.time() - t0:.1f}s ({size / 1048576 / max(0.1, time.time() - t0):.1f} MB/s)")

            fh = InputFileBig(file_id, parts, fname) if is_big else InputFile(file_id, parts, fname, "")
            if audio_only:
                attrs = [DocumentAttributeAudio(duration=duration, title=(title or "audio")[:64])]
                mime = "audio/mp4"
            else:
                attrs = [DocumentAttributeVideo(duration=duration, w=width, h=height, supports_streaming=True)]
                mime = "video/mp4"

            ts = time.time()
            sent_msg = None
            for attempt in range(4):
                try:
                    sent_msg = await client.send_file(
                        int(job["chatId"]), fh, caption=caption, parse_mode="html",
                        attributes=attrs, mime_type=mime, supports_streaming=not audio_only,
                    )
                    break
                except tg_errors.FloodWaitError as e:
                    wait = int(getattr(e, "seconds", 5)) + 2
                    log("send flood wait", wait)
                    await asyncio.sleep(wait)
                    if attempt == 3:
                        raise
                except Exception as e:
                    if attempt == 3:
                        raise
                    log("send retry:", type(e).__name__, str(e)[:120])
                    await asyncio.sleep(2 + attempt)
            log(f"mtproto message sent in {time.time() - ts:.1f}s")
            try:
                doc = getattr(getattr(sent_msg, "media", None), "document", None)
                if doc is not None and getattr(doc, "id", None):
                    import base64 as _b64
                    return {
                        "kind": "mtproto",
                        "id": str(int(doc.id)),
                        "access_hash": str(int(doc.access_hash)),
                        "file_reference": _b64.b64encode(bytes(doc.file_reference or b"")).decode("ascii"),
                        "dc_id": str(int(getattr(doc, "dc_id", 0) or 0)),
                        "audioOnly": bool(audio_only),
                    }
            except Exception as e:
                log("doc cache capture failed:", str(e)[:100])
            return None
        finally:
            for c in ([client] if client is not None else []) + extra_clients:
                try:
                    await c.disconnect()
                except Exception:
                    pass

    return asyncio.run(run())


def upload_all(job, path, audio_only, title):
    size = os.path.getsize(path)
    if size > MT_PROTO_LIMIT:
        # Telegram accepts at most 2 GB via MTProto; a single file is impossible
        raise RuntimeError(f"файл {size // 1048576} МБ больше лимита Telegram 2 ГБ (цельным файлом не отправить)")

    if size <= BOT_API_LIMIT:
        set_status(job, f"⬆️ Отправляю в Telegram… ({max(1, size // 1048576)} МБ)")
        set_progress(job, 90, "upload")
        caption = tg_caption(title)
        if audio_only:
            r = send_file_botapi(job, "sendAudio", path, caption, field="audio", mime="audio/mp4",
                                 extra={"title": (title or "audio")[:60]})
        else:
            r = send_file_botapi(job, "sendVideo", path, caption, field="video", mime="video/mp4",
                                 extra={"supports_streaming": "true"})
        if r.get("ok"):
            res_obj = r.get("result") or {}
            fld = "audio" if audio_only else "video"
            fid = (res_obj.get(fld) or {}).get("file_id") if isinstance(res_obj, dict) else None
            if fid:
                return {
                    "kind": "botapi",
                    "method": "sendAudio" if audio_only else "sendVideo",
                    "fileId": str(fid),
                    "audioOnly": bool(audio_only),
                }
            return None
        log("Bot API upload failed, trying MTProto:", r.get("description"))

    if not CFG["TG_API_ID"] or not CFG["TG_API_HASH"]:
        raise RuntimeError(
            "файл больше 48 МБ, а TG_API_ID/TG_API_HASH не заданы — цельный файл отправить нечем "
            "(нужны api_id и api_hash с my.telegram.org)"
        )

    set_status(job, f"⬆️ Отправляю цельным файлом… ({max(1, size // 1048576)} МБ)")
    set_progress(job, 85, "upload")
    return upload_mtproto(job, path, audio_only, title)


# ---------------------------------------------------------------------------
# Job processing
# ---------------------------------------------------------------------------

def _cache_get(job):
    key = str(job.get("fileKey") or "")
    if not re.match(r"^[a-f0-9]{8,64}$", key):
        return None
    try:
        r = app_api("filecacheget", {"key": key})
        return (r or {}).get("data") or None
    except Exception:
        return None


def _cache_put(job, data):
    key = str(job.get("fileKey") or "")
    if not re.match(r"^[a-f0-9]{8,64}$", key):
        return
    try:
        app_api("filecache", {"key": key, "data": data})
    except Exception as e:
        log("filecache put failed:", str(e)[:110])


def send_cached_botapi(job, title, audio_only, cached):
    """Re-sends a file already known to Telegram Bot API by its file_id (no download, no upload)."""
    file_id = cached.get("fileId")
    method = cached.get("method") or ("sendAudio" if audio_only else "sendVideo")
    if not file_id or method not in ("sendVideo", "sendAudio", "sendDocument"):
        return False
    payload = {
        "chat_id": job["chatId"],
        "caption": tg_caption(title)[:1024],
        "parse_mode": "HTML",
    }
    if method == "sendVideo":
        payload["video"] = file_id
        payload["supports_streaming"] = True
    elif method == "sendAudio":
        payload["audio"] = file_id
        payload["title"] = (title or "audio")[:60]
    else:
        payload["document"] = file_id
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{CFG['BOT_TOKEN']}/{method}",
        data=json.dumps(payload).encode("utf-8"),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=120) as r:
            j = json.loads(r.read().decode("utf-8"))
            return bool(j.get("ok"))
    except urllib.error.HTTPError as e:
        try:
            j = json.loads(e.read().decode("utf-8"))
            return bool(j.get("ok"))
        except Exception:
            return False
    except Exception:
        return False


def send_cached_mtproto(job, title, cached):
    """Re-sends a document Telegram already has via InputDocument (no download, no upload)."""
    if cached.get("kind") != "mtproto" or not cached.get("id") or cached.get("access_hash") is None:
        return False
    ensure_telethon()
    import asyncio
    import base64 as _b64
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.tl.types import InputDocument, InputMediaDocument
    try:
        api_id = int(str(CFG["TG_API_ID"]).strip())
        api_hash = str(CFG["TG_API_HASH"]).strip()
    except Exception:
        return False
    saved = ""
    try:
        saved = str((app_api("tgget") or {}).get("session") or "")
    except Exception:
        pass
    if not saved:
        return False
    try:
        fref = _b64.b64decode((cached.get("file_reference") or "").encode("ascii")) if cached.get("file_reference") else b""
    except Exception:
        fref = b""
    input_doc = InputDocument(
        id=int(cached["id"]),
        access_hash=int(cached["access_hash"]),
        file_reference=fref,
    )

    async def run():
        client = TelegramClient(StringSession(saved), api_id, api_hash, connection_retries=3, retry_delay=1)
        try:
            await client.connect()
            if await client.get_me() is None:
                return False
            await client.send_file(
                int(job["chatId"]), InputMediaDocument(input_doc),
                caption=tg_caption(title), parse_mode="html",
            )
            return True
        finally:
            try:
                await client.disconnect()
            except Exception:
                pass

    try:
        return bool(asyncio.run(run()))
    except Exception as e:
        log("cached mtproto send failed:", type(e).__name__, str(e)[:140])
        return False


def process(job):
    log("job", job.get("id"), job.get("type"), (job.get("title") or "")[:70])
    workdir = tempfile.mkdtemp(prefix="tgdl_")
    ok = False
    canceled = False
    err_text = ""
    diag = {"mode": "normal"}
    try:
        title = job.get("title") or "Видео"
        served_from_cache = False
        cached = _cache_get(job)
        if cached:
            expected_audio = str(job.get("quality") or "") == "mp3"
            if bool(cached.get("audioOnly")) != expected_audio:
                cached = None
        if cached and cached.get("kind") == "botapi" and cached.get("fileId"):
            try:
                set_status(job, f"⚡ Файл уже в Telegram — отправляю из кэша: <b>{esc(title[:200])}</b>")
                set_progress(job, 85, "upload")
                if send_cached_botapi(job, title, bool(cached.get("audioOnly")), cached):
                    served_from_cache = True
                    diag["mode"] = "cache-botapi"
                    log("served from file cache (botapi):", job.get("fileKey"))
            except JobCanceled:
                raise
            except Exception as e:
                log("cached send failed, falling back to download:", str(e)[:140])
        elif cached and cached.get("kind") == "mtproto" and cached.get("id"):
            try:
                set_status(job, f"⚡ Файл уже в Telegram — отправляю из кэша: <b>{esc(title[:200])}</b>")
                set_progress(job, 85, "upload")
                if send_cached_mtproto(job, title, cached):
                    served_from_cache = True
                    diag["mode"] = "cache-mtproto"
                    log("served from file cache (mtproto):", job.get("fileKey"))
            except JobCanceled:
                raise
            except Exception as e:
                log("cached mtproto send failed, falling back to download:", str(e)[:140])

        if not served_from_cache:
            t_dl = time.time()
            jtype = job.get("type")
            if jtype == "hls":
                path, audio_only = download_hls(job, workdir)
            elif jtype == "youtube":
                path, audio_only = download_youtube(job, workdir)
            elif jtype == "direct":
                path, audio_only = download_direct(job, workdir)
            else:
                raise RuntimeError("неизвестный тип задачи")
            diag["dlMs"] = int((time.time() - t_dl) * 1000)
            try:
                diag["bytes"] = os.path.getsize(path)
            except Exception:
                pass
            t_up = time.time()
            cache_info = upload_all(job, path, audio_only, title)
            diag["upMs"] = int((time.time() - t_up) * 1000)
            diag["mode"] = (cache_info or {}).get("kind") or "upload"
            if cache_info:
                _cache_put(job, cache_info)
        ok = True
        set_status(job, f"✅ Готово: <b>{esc(title[:400])}</b>")
    except JobCanceled:
        canceled = True
        err_text = "canceled"
        log("job canceled:", job.get("id"))
        try:
            set_status(job, "⏹ Скачивание отменено")
        except Exception:
            pass
    except Exception as e:
        err_text = str(e)[:300]
        log("job failed:", repr(e))
        for line in traceback.format_exc().splitlines()[-8:]:
            log("  ", line)
        set_status(job, f"❌ Не удалось скачать: {esc(str(e)[:350])}")
    finally:
        shutil.rmtree(workdir, ignore_errors=True)

    # Report completion to the app. A failed report must never flip an already
    # delivered file into an error; retry a few times and just log if it fails.
    if canceled:
        payload = {"id": job.get("id"), "status": "canceled"}
    else:
        payload = {"id": job.get("id"), "status": "done" if ok else "error", "diag": diag}
        if not ok:
            payload["error"] = err_text
    for attempt in range(4):
        try:
            app_api("done", payload)
            return
        except Exception as e:
            log("done report failed:", str(e)[:140])
            if attempt < 3:
                time.sleep(1.5 * (attempt + 1))


def main():
    drain = "--drain" in sys.argv  # GitHub Actions mode: process queue and exit when empty
    log("TG Media Bot download worker", VERSION, "(drain)" if drain else "")
    if not CFG["APP_URL"] or not CFG["WORKER_SECRET"] or not CFG["BOT_TOKEN"]:
        log("ERROR: заполните worker_config.json / env (APP_URL, WORKER_SECRET, BOT_TOKEN)")
        return 1

    idle_logged = False
    empty_polls = 0
    loop_fails = 0
    last_hb = 0.0
    hb_name = os.environ.get("COMPUTERNAME") or os.environ.get("RUNNER_NAME") or "cloud"
    did_work = False
    empty_since = 0.0
    last_idle_hb = 0.0
    try:
        warm_s = int(os.environ.get("WORKER_WARM_SECONDS") or "40")
    except Exception:
        warm_s = 40
    while True:
        try:
            now = time.time()
            resp = app_api("poll")
            loop_fails = 0
            if isinstance(resp, dict) and isinstance(resp.get("tgApi"), dict):
                CFG["TG_API_ID"] = str(resp["tgApi"].get("id") or CFG.get("TG_API_ID") or "")
                CFG["TG_API_HASH"] = str(resp["tgApi"].get("hash") or CFG.get("TG_API_HASH") or "")
            job = (resp or {}).get("job")
            if job:
                idle_logged = False
                empty_polls = 0
                empty_since = 0.0
                if now - last_hb > 15:
                    app_api("heartbeat", {"name": hb_name, "version": VERSION})
                    last_hb = now
                process(job)
                did_work = True
                continue
            if drain:
                empty_polls += 1
                if empty_since == 0.0:
                    empty_since = now
                if did_work and (now - empty_since) <= warm_s:
                    # Warm idle: advertise as an idle runner so new jobs reuse this runner
                    # instead of spawning a cold GitHub run (saves ~30-40s per follow-up job).
                    if now - last_idle_hb > 4:
                        try:
                            app_api("heartbeat", {"name": hb_name, "version": VERSION, "idle": True})
                        except Exception:
                            pass
                        last_idle_hb = now
                        last_hb = now
                    if not idle_logged:
                        log("warm idle: waiting", warm_s, "s for follow-up jobs…")
                        idle_logged = True
                    time.sleep(2)
                    continue
                if empty_polls >= 2:
                    log("queue empty, exiting")
                    return 0
            if not idle_logged:
                log("worker online, waiting for jobs…")
                idle_logged = True
            time.sleep(3 if not drain else 2)
        except KeyboardInterrupt:
            log("stopped")
            return 0
        except Exception as e:
            loop_fails += 1
            log("loop error:", str(e)[:200], f"(fail {loop_fails})")
            if drain and loop_fails >= 5:
                log("too many loop errors, exiting")
                return 1
            time.sleep(5)


if __name__ == "__main__":
    sys.exit(main() or 0)
