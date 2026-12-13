"""
Scheduled carousel posting, driven by Vercel Cron (see vercel.json).

Everything is kept in the project's Vercel Blob store:

* ``navbat-<hash>*.json``: the queue, newest upload wins. ``<hash>`` is derived
  from MCP_SECRET, so the file can't be found from this public source code.
* ``<nom>-01.jpg`` ...: the slides.
* ``holat/...``: empty-ish marker files recording what has been done. A marker is
  created with "no overwrite", which makes it a lock: only one run can create it.

The cron endpoint needs no secret: whoever calls it, it can only post the item
that is due in the current window, once.
"""

import asyncio
import hashlib
import hmac
import json
import os
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Set, Tuple

import httpx
import structlog

from .models.instagram_models import PublishMediaRequest

logger = structlog.get_logger(__name__)

BLOB_API = "https://vercel.com/api/blob"
TASHKENT = timezone(timedelta(hours=5))
# Local hour -> (slot, attempt). Vercel Hobby may start a job at any minute of its
# hour, so each window is two hours long. "b" only acts if "a" posted nothing.
WINDOWS = {
    12: ("12", "a"), 13: ("12", "a"), 14: ("12", "b"), 15: ("12", "b"),
    19: ("19", "a"), 20: ("19", "a"), 21: ("19", "b"), 22: ("19", "b"),
}  # fmt: skip
MAX_FAILURES = 2


def queue_prefix(secret: str, label: bytes = b"karusel-navbat") -> str:
    digest = hmac.new(secret.encode(), label, hashlib.sha256)
    return f"navbat-{digest.hexdigest()[:32]}"


class BlobStore:
    """The few Vercel Blob calls needed here, authenticated with Vercel OIDC."""

    def __init__(self, http: httpx.AsyncClient, oidc_token: str, store_id: str):
        self.http = http
        self.store_id = store_id.removeprefix("store_")
        self.base_url = f"https://{self.store_id.lower()}.public.blob.vercel-storage.com"
        self.headers = {
            "authorization": f"Bearer {oidc_token}",
            "x-vercel-blob-store-id": self.store_id,
            "x-api-version": "13",
        }

    async def list(self, prefix: str) -> List[Dict[str, Any]]:
        blobs: List[Dict[str, Any]] = []
        params = {"prefix": prefix, "limit": "1000"}
        while True:
            r = await self.http.get(BLOB_API, params=params, headers=self.headers)
            r.raise_for_status()
            page = r.json()
            blobs += page["blobs"]
            if not page.get("hasMore"):
                return blobs
            params["cursor"] = page["cursor"]

    async def create(self, pathname: str, data: Dict[str, Any]) -> bool:
        """Create a marker. Returns False if it already exists."""
        r = await self.http.put(
            BLOB_API,
            params={"pathname": pathname},
            headers={
                **self.headers,
                "x-vercel-blob-access": "public",
                "x-add-random-suffix": "0",
                "x-allow-overwrite": "0",
                "x-content-type": "application/json",
            },
            content=json.dumps(data).encode(),
        )
        if r.status_code == 400 and "already exists" in r.text:
            return False
        r.raise_for_status()
        return True

    async def read_json(self, url: str) -> Any:
        r = await self.http.get(url)
        r.raise_for_status()
        return r.json()

    async def exists(self, pathname: str) -> bool:
        """Whether a blob is there. May lag behind ``create``, so it is no lock."""
        return (await self.http.head(f"{self.base_url}/{pathname}")).status_code == 200

    async def is_jpeg(self, url: str) -> bool:
        r = await self.http.head(url)
        return r.status_code == 200 and r.headers.get("content-type") == "image/jpeg"


def waiting(
    queue: Dict[str, Any], markers: Set[str], today: Optional[str]
) -> List[Dict[str, Any]]:
    """Items not posted yet; with ``today``, only those whose date has come."""
    result = []
    for item in queue["postlar"]:
        name = item["nom"]
        failures = sum(m.startswith(f"holat/xato/{name}/") for m in markers)
        if f"holat/post/{name}" in markers or failures >= MAX_FAILURES:
            continue
        if today and item.get("sana_dan", "") > today:
            continue
        result.append(item)
    return result


async def _load(store: BlobStore, secret: str) -> Tuple[Dict[str, Any], Set[str]]:
    files, marks = await asyncio.gather(
        store.list(queue_prefix(secret)), store.list("holat/")
    )
    if not files:
        raise RuntimeError("queue file not found")
    newest = max(files, key=lambda b: b["uploadedAt"])
    queue = await store.read_json(newest["url"])
    return queue, {b["pathname"] for b in marks}


def _slides(store: BlobStore, item: Dict[str, Any]) -> List[str]:
    return [
        f"{store.base_url}/{item['nom']}-{i:02d}.jpg"
        for i in range(1, item["rasmlar"] + 1)
    ]


async def run(store: BlobStore, client: Any, secret: str, now: datetime) -> str:
    """Post the next carousel if one is due now. Returns what happened."""
    now = now.astimezone(TASHKENT)
    if now.hour not in WINDOWS:
        return "outside posting hours"
    slot_hour, attempt = WINDOWS[now.hour]
    today = now.date().isoformat()
    slot = f"{today}-{slot_hour}"

    queue, markers = await _load(store, secret)
    if slot in queue.get("otkaz", []):
        return f"slot {slot} is switched off"
    if f"holat/slot/{slot}" in markers:
        return f"slot {slot} already done"
    if not waiting(queue, markers, today):
        return "nothing to post"
    # From here on this run owns the attempt; a duplicate cron delivery stops here.
    if not await store.create(f"holat/urinish/{slot}-{attempt}", {}):
        return f"attempt {slot}-{attempt} already taken"

    live = {
        (m.caption or "").strip(): m.timestamp
        for m in await client.get_media_posts(limit=100)
    }
    for item in waiting(queue, markers, today):
        name, caption = item["nom"], item["matn"].strip()
        if caption not in live:
            break
        # Already on the page although unmarked: an earlier answer got lost.
        await store.create(f"holat/post/{name}", {"topildi": True})
        posted = live[caption]
        if posted and now - posted < timedelta(hours=4):
            await store.create(f"holat/slot/{slot}", {"nom": name})
            return f"{name} was already posted for {slot}"
    else:
        return "nothing to post"

    try:
        urls = _slides(store, item)
        if not all(await asyncio.gather(*(store.is_jpeg(u) for u in urls))):
            raise RuntimeError("a slide is missing")
        result = await client.publish_media(
            PublishMediaRequest(image_urls=urls, caption=caption)
        )
    except Exception as e:  # the "b" attempt, or the next slot, tries again
        await store.create(f"holat/xato/{name}/{slot}-{attempt}", {})
        return f"FAILED {name}: {type(e).__name__}"
    await store.create(f"holat/post/{name}", {"id": result.id})
    await store.create(f"holat/slot/{slot}", {"nom": name})
    return f"posted {name}"


async def status(store: BlobStore, client: Any, secret: str) -> Dict[str, Any]:
    """Check everything a real run needs, without posting anything."""
    queue, markers = await _load(store, secret)
    today = datetime.now(TASHKENT).date().isoformat()
    left = waiting(queue, markers, None)
    live = {(m.caption or "").strip() for m in await client.get_media_posts(limit=100)}
    urls = [u for item in left for u in _slides(store, item)]
    gate = asyncio.Semaphore(20)

    async def missing(url: str) -> Optional[str]:
        async with gate:
            return None if await store.is_jpeg(url) else url

    bad = [u for u in await asyncio.gather(*map(missing, urls)) if u]
    # Second create must be refused, or the locks would not protect anything.
    probe = f"holat/sinov/{datetime.now(timezone.utc):%Y%m%dT%H%M%S%f}"
    first, second = await store.create(probe, {}), await store.create(probe, {})
    return {
        "kutmoqda": len(left),
        "keyingi": [i["nom"] for i in waiting(queue, markers, today)[:3]],
        "joylangan": sorted(m[11:] for m in markers if m.startswith("holat/post/")),
        "slotlar": sorted(m[11:] for m in markers if m.startswith("holat/slot/"))[-6:],
        "xatolar": sorted(m[11:] for m in markers if m.startswith("holat/xato/")),
        "otkaz": queue.get("otkaz", []),
        "sahifada_bor": [i["nom"] for i in left if i["matn"].strip() in live],
        "yoq_rasmlar": bad,
        "qulf_ishlaydi": first and not second,
    }


def make_store(http: httpx.AsyncClient, oidc_token: str) -> BlobStore:
    return BlobStore(http, oidc_token, os.environ["BLOB_STORE_ID"])
