#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
TG Media Bot — download worker v3 (standard library + optional Telethon).

- Polls the bot queue (/api/worker), downloads YouTube videos (Invidious proxy
  streams) or HLS streams (LordFilm / LordSerial — direct CDN or via the bot's
  signed proxy) and uploads the WHOLE file to Telegram:
  * files <= 48 MB -> Telegram Bot API (sendVideo / sendAudio / sendDocument)
  * files >  48 MB -> MTProto upload (Telethon, bot token) up to 2 GB, one file

Needed for big single-file uploads: TG_API_ID / TG_API_HASH (my.telegram.org).
Run:  python3 tg_worker.py [--drain]
"""
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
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
VERSION = "3.0"
BOT_API_LIMIT = 48 * 1024 * 1024        # Bot API path threshold
MT_PROTO_LIMIT = 2000 * 1024 * 1024     # Telegram MTProto upload limit (2 GB)


def log(*args):
    print(time.strftime("%H:%M:%S"), *args, flush=True)


def load_config():
    cfg = {
        "APP_URL": os.environ.get("APP_URL", "").rstrip("/"),
        "WORKER_SECRET": os.environ.get("WORKER_SECRET", ""),
        "BOT_TOKEN": os.environ.get("BOT_TOKEN", ""),
        "TG_API_ID": os.environ.get("TG_API_ID", ""),
        "TG_API_HASH": os.environ.get("TG_API_HASH", ""),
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
# Downloaders
# ---------------------------------------------------------------------------

def http_download(url, dest, on_bytes=None, timeout=90):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    try:
        resp = urllib.request.urlopen(req, timeout=timeout)
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code} on {url.split('?')[0][:140]} ({e.reason})") from None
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
    return dest


def prepare_direct_master(direct_url, max_height, workdir):
    """Download the master playlist straight from the CDN, filter variants by
    max_height and make all URIs absolute, so ffmpeg reads it directly."""
    req = urllib.request.Request(direct_url, headers={"User-Agent": "Mozilla/5.0", "Accept": "*/*"})
    with urllib.request.urlopen(req, timeout=40) as r:
        text = r.read().decode("utf-8", "replace")
    if "#EXTM3U" not in text:
        raise RuntimeError("direct master is not an m3u8 playlist")

    lines = text.splitlines()
    out = []
    kept = 0
    i = 0
    while i < len(lines):
        line = lines[i]
        if re.match(r"^#EXT-X-STREAM-INF", line, re.I):
            mm = re.search(r"RESOLUTION=\d+x(\d+)", line, re.I)
            h = int(mm.group(1)) if mm else 0
            j = i + 1
            while j < len(lines) and not lines[j].strip():
                j += 1
            uri = lines[j].strip() if j < len(lines) else ""
            if max_height and max_height > 0 and h and h > max_height:
                i = j + 1
                continue
            out.append(line)
            if uri and not uri.startswith("#"):
                out.append(urllib.parse.urljoin(direct_url, uri))
                kept += 1
                i = j + 1
                continue
            i += 1
            continue
        out.append(re.sub(r'URI="([^"]+)"', lambda m: 'URI="' + urllib.parse.urljoin(direct_url, m.group(1)) + '"', line))
        i += 1

    if kept == 0:
        out = lines
    path = os.path.join(workdir, "master.m3u8")
    with open(path, "w", encoding="utf-8") as f:
        f.write("\n".join(out))
    return path


def download_hls(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    set_status(job, f"⬇️ Скачиваю поток: <b>{esc(job.get('title'))}</b>…")

    attempts = []
    if job.get("directUrl"):
        attempts.append(("direct", job.get("directUrl"), int(job.get("maxHeight") or 0)))
    attempts.append(("proxy", job.get("url"), 0))

    last_err = None
    for kind, url, mh in attempts:
        if not url:
            continue
        try:
            try:
                os.remove(out)
            except OSError:
                pass
            if kind == "direct":
                master = prepare_direct_master(url, mh, workdir)
                run_ffmpeg(["-http_persistent", "0", "-i", master, "-c", "copy", "-movflags", "+faststart", "-y", out])
            else:
                run_ffmpeg(["-http_persistent", "0", "-i", url, "-c", "copy", "-movflags", "+faststart", "-y", out])
            if os.path.exists(out) and os.path.getsize(out) > 0:
                log("hls download via", kind, os.path.getsize(out), "bytes")
                return out, False
        except Exception as e:
            last_err = e
            log(f"hls via {kind} failed:", repr(e)[:220])
            if kind == "proxy":
                break
    raise RuntimeError(f"ffmpeg: {last_err}")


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
            last_err = f"{type(e).__name__}: {str(e)[:180]}"
    raise RuntimeError(f"Invidious: {last_err}")


def download_youtube(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    last_err = None
    for attempt in range(3):
        set_status(job, f"🔎 Ищу поток: <b>{esc(job.get('title'))}</b>…")
        try:
            info = resolve_youtube(job)

            if info.get("audio_only"):
                apath0 = os.path.join(workdir, "audio.m4a")
                http_download(info["audio_url"], apath0, lambda g, t: set_status(job, f"⬇️ Аудио… {g // 1048576} МБ"))
                return apath0, True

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
            set_status(job, "🔗 Собираю видео…")
            run_ffmpeg(["-i", vpath, "-i", apath, "-c", "copy", "-movflags", "+faststart", "-y", out])
            return out, False
        except Exception as e:
            last_err = e
            log(f"youtube attempt {attempt + 1} failed:", repr(e)[:220])
            time.sleep(2)
    raise RuntimeError(f"youtube: {last_err}")


def download_direct(job, workdir):
    out = os.path.join(workdir, "source.mp4")
    set_status(job, f"⬇️ Скачиваю файл: <b>{esc(job.get('title'))}</b>…")
    http_download(job["url"], out, lambda g, t: set_status(job, f"⬇️ Скачано {g // 1048576} МБ"))
    return out, False


# ---------------------------------------------------------------------------
# Upload: whole file (Bot API for <=48 MB, MTProto/Telethon for bigger)
# ---------------------------------------------------------------------------

def tg_caption(title):
    return f"<b>{esc(title)}</b>"[:1000]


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
    """Upload the whole file via MTProto (Telethon + bot token), up to 2 GB."""
    ensure_telethon()
    from telethon import TelegramClient
    from telethon.sessions import StringSession
    from telethon.tl.types import DocumentAttributeAudio, DocumentAttributeVideo
    import asyncio

    try:
        api_id = int(str(CFG["TG_API_ID"]).strip())
        api_hash = str(CFG["TG_API_HASH"]).strip()
    except Exception:
        raise RuntimeError("не заданы TG_API_ID / TG_API_HASH (my.telegram.org) для больших файлов")

    duration = int(probe_duration(path) or 0)
    width, height = (0, 0) if audio_only else probe_dims(path)
    caption = tg_caption(title)

    async def run():
        client = TelegramClient(StringSession(), api_id, api_hash, connection_retries=5, retry_delay=2)
        await client.start(bot_token=CFG["BOT_TOKEN"])
        try:
            last = [0.0]

            async def progress(sent, total):
                now = time.time()
                if now - last[0] > 3 or sent >= total:
                    last[0] = now
                    pct = int(sent * 100 / total) if total else 0
                    set_status(
                        job,
                        f"⬆️ Отправляю в Telegram… {pct}% ({sent // 1048576}/{max(1, total // 1048576)} МБ)",
                    )

            entity = int(job["chatId"])
            if audio_only:
                attrs = [DocumentAttributeAudio(duration=duration, title=(title or "audio")[:64])]
                await client.send_file(
                    entity, path, caption=caption, parse_mode="html", attributes=attrs,
                    mime_type="audio/mp4", progress_callback=progress,
                )
            else:
                attrs = [DocumentAttributeVideo(duration=duration, w=width, h=height, supports_streaming=True)]
                await client.send_file(
                    entity, path, caption=caption, parse_mode="html", attributes=attrs,
                    mime_type="video/mp4", progress_callback=progress, supports_streaming=True,
                )
        finally:
            await client.disconnect()

    asyncio.run(run())


def upload_all(job, path, audio_only, title):
    size = os.path.getsize(path)
    if size > MT_PROTO_LIMIT:
        # Telegram accepts at most 2 GB via MTProto; a single file is impossible
        raise RuntimeError(f"файл {size // 1048576} МБ больше лимита Telegram 2 ГБ (цельным файлом не отправить)")

    if size <= BOT_API_LIMIT:
        set_status(job, f"⬆️ Отправляю в Telegram… ({max(1, size // 1048576)} МБ)")
        caption = tg_caption(title)
        if audio_only:
            r = send_file_botapi(job, "sendAudio", path, caption, field="audio", mime="audio/mp4",
                                 extra={"title": (title or "audio")[:60]})
        else:
            r = send_file_botapi(job, "sendVideo", path, caption, field="video", mime="video/mp4",
                                 extra={"supports_streaming": "true"})
        if r.get("ok"):
            return
        log("Bot API upload failed, trying MTProto:", r.get("description"))

    if not CFG["TG_API_ID"] or not CFG["TG_API_HASH"]:
        raise RuntimeError(
            "файл больше 48 МБ, а TG_API_ID/TG_API_HASH не заданы — цельный файл отправить нечем "
            "(нужны api_id и api_hash с my.telegram.org)"
        )

    set_status(job, f"⬆️ Отправляю цельным файлом… ({max(1, size // 1048576)} МБ)")
    upload_mtproto(job, path, audio_only, title)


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
        upload_all(job, path, audio_only, title)
        set_status(job, f"✅ Готово: <b>{esc(title)}</b>")
        app_api("done", {"id": job.get("id"), "status": "done"})
    except Exception as e:
        log("job failed:", repr(e))
        for line in traceback.format_exc().splitlines()[-8:]:
            log("  ", line)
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
            if isinstance(resp, dict) and isinstance(resp.get("tgApi"), dict):
                CFG["TG_API_ID"] = str(resp["tgApi"].get("id") or CFG.get("TG_API_ID") or "")
                CFG["TG_API_HASH"] = str(resp["tgApi"].get("hash") or CFG.get("TG_API_HASH") or "")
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
