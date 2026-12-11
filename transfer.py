"""Copy files (videos, PDFs, etc.) from a Telegram group to Google Drive, driven by ranges.yaml.

Resume logic: every file is named "<message id> - <caption title>.<ext>".
At startup the script lists the Drive folder and skips any message ID
already there, so each run continues where the last one stopped.
"""
import asyncio
import os
import re
import subprocess
import sys
import time

import yaml
from telethon import TelegramClient, errors
from telethon.sessions import StringSession

API_ID = int(os.environ["TG_API_ID"])
API_HASH = os.environ["TG_API_HASH"]
SESSION = os.environ["TG_SESSION"]
REMOTE = os.environ.get("DRIVE_DEST") or "gdrive:Telegram Videos"
RUN_MINUTES = float(os.environ.get("RUN_MINUTES") or "300")
TMP = "/tmp/tgdl"
PARALLEL = int(os.environ.get("PARALLEL") or "8")  # simultaneous download streams
PART = 512 * 1024  # Telegram's maximum request size

START = time.monotonic()


def minutes_left():
    return RUN_MINUTES - (time.monotonic() - START) / 60


def clean(text, limit=120):
    text = re.sub(r'[\\/:*?"<>|\r\n\t]+', " ", text or "")
    text = re.sub(r"\s+", " ", text).strip()
    return text[:limit].rstrip(" .") or "file"


def parse_group(g):
    """Accepts a username, @username, t.me link, t.me/c/ link or numeric ID."""
    g = str(g).strip()
    m = re.search(r"t\.me/(c/)?([^/\s]+)", g)
    if m:
        return int("-100" + m.group(2)) if m.group(1) else m.group(2)
    if g.lstrip("-").isdigit():
        return int(g)
    return g.lstrip("@")


def ids_already_in_drive():
    r = subprocess.run(["rclone", "lsf", "-R", "--files-only", REMOTE],
                       capture_output=True, text=True)
    if r.returncode != 0:
        if "not found" in r.stderr.lower():
            return set()  # destination folder doesn't exist yet
        sys.exit("rclone could not list Drive:\n" + r.stderr)
    ids = set()
    for line in r.stdout.splitlines():
        m = re.match(r"(\d+) - ", line.rsplit("/", 1)[-1])
        if m:
            ids.add(int(m.group(1)))
    return ids


def is_wanted(msg):
    """Any message carrying a file: videos, PDFs, documents, photos, audio, etc.
    Stickers are skipped."""
    return msg.file is not None and msg.sticker is None


def make_progress(msg_id, every=30):
    """Prints a progress line every `every` seconds during a download."""
    state = {"t": time.monotonic(), "bytes": 0}

    def callback(current, total):
        now = time.monotonic()
        if now - state["t"] < every and current < total:
            return
        speed = (current - state["bytes"]) / 1e6 / max(now - state["t"], 0.001)
        pct = current * 100 / total if total else 0
        left = (total - current) / 1e6 / speed / 60 if speed > 0 else 0
        print(f"[{msg_id}] {current / 1e6:.0f}/{total / 1e6:.0f} MB ({pct:.0f}%) "
              f"{speed:.1f} MB/s, ~{left:.0f} min left", flush=True)
        state["t"], state["bytes"] = now, current

    return callback


async def fast_download(client, msg, path, progress):
    """Downloads a file as PARALLEL segments at once instead of one chunk at a time.
    Small files and photos fall back to the normal single-stream download."""
    doc = msg.document
    size = msg.file.size or 0
    if doc is None or size < 10 * 1024 * 1024 or PARALLEL <= 1:
        return await client.download_media(msg, file=path, progress_callback=progress)

    total_parts = (size + PART - 1) // PART
    per_worker = (total_parts + PARALLEL - 1) // PARALLEL
    received = 0

    with open(path, "wb") as fh:
        fh.truncate(size)

        async def worker(first_part):
            nonlocal received
            count = min(per_worker, total_parts - first_part)
            if count <= 0:
                return
            pos = first_part * PART
            async for chunk in client.iter_download(doc, offset=pos, request_size=PART,
                                                    limit=count, file_size=size):
                fh.seek(pos)
                fh.write(chunk)
                pos += len(chunk)
                received += len(chunk)
                progress(received, size)

        await asyncio.gather(*(worker(i * per_worker) for i in range(PARALLEL)))

    if received != size:
        raise RuntimeError(f"incomplete download: {received} of {size} bytes")
    return path


def upload(local, dest):
    r = subprocess.run(["rclone", "copyto", local, dest,
                        "--drive-chunk-size", "64M", "--retries", "5",
                        "--stats", "30s", "--stats-one-line",
                        "--stats-log-level", "NOTICE"])
    return r.returncode == 0


async def main():
    with open("ranges.yaml", encoding="utf-8") as fh:
        cfg = yaml.safe_load(fh)
    group = parse_group(cfg["group"])
    ranges = cfg.get("ranges") or []

    done = ids_already_in_drive()
    print(f"{len(done)} files already in Drive. Time budget: {RUN_MINUTES:.0f} min")
    os.makedirs(TMP, exist_ok=True)

    total_mb, total_min, count = 0.0, 0.0, 0

    async with TelegramClient(StringSession(SESSION), API_ID, API_HASH,
                              flood_sleep_threshold=600) as client:
        if isinstance(group, int):
            await client.get_dialogs()  # needed to resolve private groups by ID
        entity = await client.get_entity(group)

        for rng in ranges:
            start, end = int(rng["from"]), int(rng["to"])
            folder = "/".join(clean(rng[k], 80) for k in ("source", "subject") if rng.get(k))
            print(f"\n== {start}-{end} -> {folder or '(root)'}")

            async for msg in client.iter_messages(entity, min_id=start - 1,
                                                  max_id=end + 1, reverse=True):
                if msg.id in done or not is_wanted(msg):
                    continue

                size_mb = (msg.file.size or 0) / 1e6
                rate = total_mb / total_min if total_min > 0 else None  # MB per minute
                if minutes_left() <= 0 or (rate and size_mb / rate > minutes_left()):
                    print(f"\nStopping before {msg.id} to stay inside the time limit.")
                    print(f"Done this run: {count} files, {total_mb / 1000:.1f} GB")
                    return

                title = clean((msg.message or "").split("\n")[0] or msg.file.name)
                ext = msg.file.ext or ".bin"
                if title.lower().endswith(ext.lower()):
                    title = title[: -len(ext)]
                name = f"{msg.id:06d} - {title}{ext}"
                dest = "/".join(p for p in (REMOTE, folder, name) if p)
                local = os.path.join(TMP, f"{msg.id}{ext}")

                t0 = time.monotonic()
                try:
                    print(f"[{msg.id}] {size_mb:.0f} MB downloading...", flush=True)
                    await fast_download(client, msg, local, make_progress(msg.id))
                    print(f"[{msg.id}] downloaded, uploading to Drive...", flush=True)
                    ok = upload(local, dest)
                except errors.FloodWaitError as e:
                    print(f"Telegram asked to wait {e.seconds}s; stopping this run.")
                    return
                except Exception as e:  # keep going on a single bad file
                    print(f"[{msg.id}] failed: {e}")
                    ok = False
                finally:
                    if os.path.exists(local):
                        os.remove(local)

                if ok:
                    mins = (time.monotonic() - t0) / 60
                    total_mb += size_mb
                    total_min += mins
                    count += 1
                    done.add(msg.id)
                    print(f"[{msg.id}] uploaded in {mins:.1f} min")
                else:
                    print(f"[{msg.id}] not uploaded, will retry next run")

    print(f"\nAll listed ranges finished. This run: {count} files, {total_mb / 1000:.1f} GB")


if __name__ == "__main__":
    asyncio.run(main())
