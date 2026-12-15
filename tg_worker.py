#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TG Media Bot — download worker (standard library only).

Polls the bot queue (/api/worker), downloads YouTube videos (via Invidious proxy
streams) or HLS streams (LordFilm / LordSerial through the bot's signed proxy),
splits files into <=48 MB parts with ffmpeg and uploads them to Telegram via
the Bot API (Bot API upload limit is 50 MB per file).

Run:  start_worker.bat   (Windows)  or  python tg_worker.py
Config: worker_config.json next to this file (APP_URL, WORKER_SECRET, BOT_TOKEN).
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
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
VERSION = "2.0"
LIMIT = 48 * 1024 * 1024          # target part size
TG_LIMIT = 50 * 1024 * 1024       # Bot API upload limit


def log(*args):
    print(time.strftime("%H:%M:%S"), *args, flush=True)


def load_config():
    cfg = {
        "APP_URL": os.environ.get("APP_URL", "").rstrip("/"),
        "WORKER_SECRET": os.environ.get("WORKER_SECRET", ""),
        "BOT_TOKEN": os.environ.get("BOT_TOKEN", ""),
        "INVIDIOUS_API_URLS": os.environ.get("INVIDIOUS_API_URLS", "https://yt.chocolatemoo53.com"),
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
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode("utf-8") or "{}")


# ---------------------------------------------------------------------------
# Telegram helpers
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


def set_status(job, text):
    mid = job.get("statusMessageId")
    if not mid:
        return
    tg_json("editMessageText", {
        "chat_id": job["chatId"],
        "message_id": mid,
        "text": text[:4000],
        "parse_mode": "HTML",
    })


def send_file(job, method, path, caption, field="video", mime="video/mp4", extra=None):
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

def run_ffmpeg(args, timeout=None):
    cmd = [CFG["FFMPEG"], "-hide_banner", "-loglevel", "error", "-nostdin"] + args
    p = subprocess.run(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=timeout,
    )
    if p.returncode != 0:
        raise RuntimeError((p.stderr or "").strip()[-500:] or f"ffmpeg exit {p.returncode}")


def probe_duration(path):
    try:
        p = subprocess.run(
            [CFG["FFPROBE"], "-v", "error", "-show_entries", "format=duration", "-of", "json", path],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            timeout=120,
        )
        d = json.loads(p.stdout or "{}").get("format", {}).get("duration")
        return float(d) if d else 0.0
    except Exception:
        return 0.0


# ---------------------------------------------------------------------------
# Downloaders
# ---------------------------------------------------------------------------

def http_download(url, dest, on_bytes=None, timeout=90):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=timeout) as r, open(dest, "wb") as f:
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
    return dest


def download_hls(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    set_status(job, f"⬇️ Скачиваю поток: <b>{esc(job.get('title'))}</b>…")
    last = None
    for _ in range(2):
        try:
            run_ffmpeg(["-http_persistent", "0", "-i", job["url"], "-c", "copy", "-movflags", "+faststart", "-y", out])
            if os.path.exists(out) and os.path.getsize(out) > 0:
                return out, False
        except Exception as e:
            last = e
            time.sleep(2)
    raise RuntimeError(f"ffmpeg: {last}")


def resolve_youtube(job):
    bases = [b.strip().rstrip("/") for b in CFG["INVIDIOUS_API_URLS"].split(",") if b.strip()]
    vid = job.get("videoId") or ""
    want = str(job.get("quality") or "720")
    last_err = None

    for base in bases:
        try:
            req = urllib.request.Request(
                f"{base}/api/v1/videos/{vid}?local=true",
                headers={"User-Agent": "Mozilla/5.0", "Accept": "application/json"},
            )
            with urllib.request.urlopen(req, timeout=40) as r:
                data = json.loads(r.read().decode("utf-8"))
            if not data or data.get("error"):
                last_err = (data or {}).get("error")
                continue

            adaptive = data.get("adaptiveFormats") or []

            def absolute(u):
                return u if u.startswith("http") else base + u

            if want == "mp3":
                auds = [f for f in adaptive if "audio" in (f.get("type") or "") and f.get("url")]
                auds.sort(key=lambda f: int(f.get("bitrate") or 0), reverse=True)
                if auds:
                    return {"audio_only": True, "audio_url": absolute(auds[0]["url"]), "title": data.get("title")}
                continue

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
                    "bitrate": int(f.get("bitrate") or 0),
                })
            vids = [v for v in vids if v["h"] <= target_h] or vids
            if not vids:
                continue
            vids.sort(key=lambda v: (v["avc"], v["h"], v["bitrate"]), reverse=True)
            pick = vids[0]

            auds = [
                f for f in adaptive
                if "audio" in (f.get("type") or "") and "mp4" in (f.get("type") or "") and f.get("url")
            ]
            auds.sort(key=lambda f: int(f.get("bitrate") or 0), reverse=True)
            if not auds:
                continue
            return {
                "audio_only": False,
                "video_url": pick["url"],
                "audio_url": absolute(auds[0]["url"]),
                "title": data.get("title"),
                "height": pick["h"],
            }
        except Exception as e:
            last_err = e
    raise RuntimeError(f"Invidious: {last_err}")


def download_youtube(job, workdir):
    set_status(job, f"🔎 Ищу поток: <b>{esc(job.get('title'))}</b>…")
    info = resolve_youtube(job)

    if info.get("audio_only"):
        out = os.path.join(workdir, "audio.m4a")
        http_download(info["audio_url"], out, lambda g, t: set_status(job, f"⬇️ Аудио… {g // 1048576} МБ"))
        return out, True

    vpath = os.path.join(workdir, "video.mp4")
    apath = os.path.join(workdir, "audio.m4a")
    set_status(job, f"⬇️ Скачиваю видео ({info.get('height', '?')}p)…")
    http_download(
        info["video_url"],
        vpath,
        lambda g, t: set_status(
            job,
            f"⬇️ Видео… {g // 1048576} МБ" + (f" / {t // 1048576} МБ" if t else ""),
        ),
    )
    set_status(job, "⬇️ Скачиваю аудиодорожку…")
    http_download(info["audio_url"], apath)
    out = os.path.join(workdir, "source.mp4")
    set_status(job, "🔗 Собираю видео…")
    run_ffmpeg(["-i", vpath, "-i", apath, "-c", "copy", "-movflags", "+faststart", "-y", out])
    return out, False


def download_direct(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    set_status(job, f"⬇️ Скачиваю файл: <b>{esc(job.get('title'))}</b>…")
    http_download(job["url"], out, lambda g, t: set_status(job, f"⬇️ Скачано {g // 1048576} МБ"))
    return out, False


# ---------------------------------------------------------------------------
# Upload / split
# ---------------------------------------------------------------------------

def tg_caption(title, part=None, total=None):
    s = f"<b>{esc(title)}</b>"
    if part:
        s += f"\nЧасть {part}/{total}"
    return s[:1000]


def send_media(job, path, title, audio_only=False, part=None, total=None):
    caption = tg_caption(title, part, total)
    if audio_only:
        r = send_file(job, "sendAudio", path, caption, field="audio", mime="audio/mp4",
                      extra={"title": (title or "audio")[:60]})
    else:
        r = send_file(job, "sendVideo", path, caption, field="video", mime="video/mp4",
                      extra={"supports_streaming": "true"})
    if not r.get("ok"):
        desc = str(r.get("description") or r)
        log("sendVideo failed:", desc)
        if any(k in desc.lower() for k in ("too big", "too large", "413", "request entity")):
            return {"ok": False, "too_big": True, "description": desc}
        r2 = send_file(job, "sendDocument", path, caption, field="document",
                       mime="audio/mp4" if audio_only else "video/mp4")
        if not r2.get("ok"):
            log("sendDocument failed:", r2.get("description"))
        return r2
    return r


def split_media(job, path, workdir, audio_only=False, max_size=LIMIT):
    duration = probe_duration(path)
    size = os.path.getsize(path)
    if duration <= 0:
        raise RuntimeError("ffprobe: не удалось определить длительность для нарезки")
    parts = max(2, int(size // (max_size * 0.9)) + 1)

    for attempt in range(5):
        seg_time = duration / parts + 1.0
        outdir = os.path.join(workdir, "parts")
        shutil.rmtree(outdir, ignore_errors=True)
        os.makedirs(outdir)
        ext = "m4a" if audio_only else "mp4"
        pattern = os.path.join(outdir, f"part_%03d.{ext}")
        set_status(job, f"✂️ Режу на части (~{parts} шт.)…")
        args = ["-i", path, "-c", "copy"]
        if not audio_only:
            args += ["-map", "0", "-f", "segment", "-segment_time", str(seg_time),
                     "-reset_timestamps", "1", "-segment_format", "mp4", "-y", pattern]
        else:
            args += ["-f", "segment", "-segment_time", str(seg_time),
                     "-reset_timestamps", "1", "-y", pattern]
        run_ffmpeg(args)
        files = sorted(os.path.join(outdir, f) for f in os.listdir(outdir))
        biggest = max((os.path.getsize(f) for f in files), default=0)
        log(f"split attempt {attempt + 1}: {len(files)} parts, max {biggest // 1048576} MB")
        if files and biggest <= max_size:
            return files
        parts = int(parts * 1.35) + 1
    raise RuntimeError("не удалось нарезать файл под лимит 50 МБ")


def upload_all(job, path, audio_only, title, workdir):
    size = os.path.getsize(path)
    if size <= LIMIT:
        set_status(job, f"⬆️ Отправляю в Telegram… ({max(1, size // 1048576)} МБ)")
        r = send_media(job, path, title, audio_only=audio_only)
        if r.get("ok") or not r.get("too_big"):
            return
        log("Telegram said too big, splitting")

    files = split_media(job, path, workdir, audio_only=audio_only)
    total = len(files)
    for i, fpath in enumerate(files, 1):
        set_status(job, f"⬆️ Отправляю часть {i}/{total}…")
        r = send_media(job, fpath, title, audio_only=audio_only, part=i, total=total)
        if not r.get("ok"):
            log("part upload failed:", r.get("description"))
            time.sleep(2)
            send_media(job, fpath, title, audio_only=audio_only, part=i, total=total)
        time.sleep(0.7)


# ---------------------------------------------------------------------------
# Job processing
# ---------------------------------------------------------------------------

def process(job):
    log("job", job.get("id"), job.get("type"), (job.get("title") or "")[:70])
    workdir = tempfile.mkdtemp(prefix="tgdl_")
    try:
        jtype = job.get("type")
        if jtype == "hls":
            path, audio_only = download_hls(job, workdir)
        elif jtype == "youtube":
            path, audio_only = download_youtube(job, workdir)
        elif jtype == "direct":
            path, audio_only = download_direct(job, workdir)
        else:
            raise RuntimeError("неизвестный тип задачи")

        title = job.get("title") or "Видео"
        upload_all(job, path, audio_only, title, workdir)
        set_status(job, f"✅ Готово: <b>{esc(title)}</b>")
        app_api("done", {"id": job.get("id"), "status": "done"})
    except Exception as e:
        log("job failed:", repr(e))
        set_status(job, f"❌ Не удалось скачать: {esc(str(e))[:350]}")
        try:
            app_api("done", {"id": job.get("id"), "status": "error", "error": str(e)[:300]})
        except Exception:
            pass
    finally:
        shutil.rmtree(workdir, ignore_errors=True)


def main():
    drain = "--drain" in sys.argv  # GitHub Actions mode: process queue and exit when empty
    log("TG Media Bot download worker", VERSION, "(drain)" if drain else "")
    if not CFG["APP_URL"] or not CFG["WORKER_SECRET"] or not CFG["BOT_TOKEN"]:
        log("ERROR: заполните worker_config.json / env (APP_URL, WORKER_SECRET, BOT_TOKEN)")
        return 1

    idle_logged = False
    empty_polls = 0
    while True:
        try:
            app_api("heartbeat", {"name": os.environ.get("COMPUTERNAME") or "cloud", "version": VERSION})
            resp = app_api("poll")
            job = (resp or {}).get("job")
            if job:
                idle_logged = False
                empty_polls = 0
                process(job)
                continue
            if drain:
                empty_polls += 1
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
            log("loop error:", e)
            time.sleep(5)


if __name__ == "__main__":
    sys.exit(main() or 0)
