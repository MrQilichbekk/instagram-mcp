"""
Scheduled stories, driven by Vercel Cron (see vercel.json).

Uses the same Blob store as the carousels. The queue file ``navbat-<hash>*.json``
(newest upload wins) lists image names: ``{"storylar": ["story-2026-12-15-1"]}``.
The date and the number in a name say when it is due, so a story that missed its
slot is never posted on another day. ``holat/story/<name>`` is created before
posting and works as a lock: each story is tried once and can't be posted twice.
"""

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Set, Tuple

from .carousel_cron import TASHKENT, BlobStore, queue_prefix
from .models.instagram_models import PublishMediaRequest

# Local hour -> number of the day's story. Vercel Hobby may start a job at any
# minute of its hour; the second hour is a backup for a job that never started.
WINDOWS = {9: 1, 10: 1, 14: 2, 15: 2, 18: 3, 19: 3}
LABEL = b"story-navbat"


async def _load(store: BlobStore, secret: str) -> Tuple[List[str], Set[str]]:
    files, marks = await asyncio.gather(
        store.list(queue_prefix(secret, LABEL)), store.list("holat/story")
    )
    if not files:
        return [], set()
    newest = max(files, key=lambda b: b["uploadedAt"])
    queue = await store.read_json(newest["url"])
    return queue["storylar"], {b["pathname"] for b in marks}


def _url(store: BlobStore, name: str) -> str:
    return f"{store.base_url}/{name}.jpg"


async def run(store: BlobStore, client: Any, secret: str, now: datetime) -> str:
    """Post the story that is due now, if any. Returns what happened."""
    now = now.astimezone(TASHKENT)
    if now.hour not in WINDOWS:
        return "outside story hours"
    name = f"story-{now.date().isoformat()}-{WINDOWS[now.hour]}"
    queue, markers = await _load(store, secret)
    if name not in queue:
        return f"{name} is not in the queue"
    if f"holat/story/{name}" in markers:
        return f"{name} already done"
    if not await store.is_jpeg(_url(store, name)):
        return f"{name} has no image"
    if not await store.create(f"holat/story/{name}", {}):
        return f"{name} already taken"
    try:
        result = await client.publish_media(
            PublishMediaRequest(image_url=_url(store, name), story=True)
        )
    except Exception as e:
        # Instagram may have posted it before the error, so it is not tried again.
        await store.create(f"holat/story-xato/{name}", {})
        return f"FAILED {name}: {type(e).__name__}"
    await store.create(f"holat/story-ok/{name}", {"id": result.id})
    return f"posted {name}"


async def status(store: BlobStore, secret: str, now: datetime) -> Dict[str, Any]:
    """Report on the queue without posting anything."""
    queue, markers = await _load(store, secret)
    today = now.astimezone(TASHKENT).date().isoformat()
    left = [
        n for n in queue if n[6:16] >= today and f"holat/story/{n}" not in markers
    ]
    gate = asyncio.Semaphore(20)

    async def ready(name: str) -> bool:
        async with gate:
            return await store.is_jpeg(_url(store, name))

    found = await asyncio.gather(*map(ready, left))

    def marked(folder: str) -> List[str]:
        return sorted(m[len(folder) :] for m in markers if m.startswith(folder))

    return {
        "kutmoqda": len(left),
        "keyingi": left[:3],
        "oxirgi": left[-1:],
        "joylangan": marked("holat/story-ok/"),
        "xatolar": marked("holat/story-xato/"),
        "yoq_rasmlar": [n for n, ok in zip(left, found) if not ok],
    }
