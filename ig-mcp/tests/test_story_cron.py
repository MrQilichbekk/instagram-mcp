"""Tests for the scheduled stories."""

import asyncio
from datetime import datetime
from types import SimpleNamespace

import pytest

from src import carousel_cron, story_cron as sc


def at(day, hour, minute=30):
    return datetime(2026, 12, day, hour, minute, tzinfo=carousel_cron.TASHKENT)


class FakeStore:
    base_url = "https://blob.example.com"

    def __init__(self, names):
        self.names, self.markers, self.jpegs = names, set(), True
        self.stale = False

    async def list(self, prefix):
        if prefix.startswith("holat/"):
            return [{"pathname": m} for m in self.markers if m.startswith(prefix)]
        assert prefix == carousel_cron.queue_prefix("s", sc.LABEL)
        assert prefix != carousel_cron.queue_prefix("s")
        return [{"url": "q", "uploadedAt": "1"}] if self.names else []

    async def read_json(self, url):
        return {"storylar": self.names}

    async def create(self, pathname, data):
        if pathname in self.markers:
            return False
        self.markers.add(pathname)
        return True

    async def exists(self, pathname):
        return not self.stale and pathname in self.markers

    async def is_jpeg(self, url):
        return self.jpegs


class FakeClient:
    def __init__(self):
        self.posted, self.fail = [], False

    async def publish_media(self, request):
        assert request.story is True and not request.caption
        await asyncio.sleep(0)
        self.posted.append(str(request.image_url).rsplit("/", 1)[1])
        if self.fail:
            raise TimeoutError
        return SimpleNamespace(id="1")


@pytest.fixture
def store():
    return FakeStore([f"story-2026-12-{d}-{n}" for d in (15, 16) for n in (1, 2, 3)])


def go(store, client, when):
    return asyncio.run(sc.run(store, client, "s", when))


def test_every_hour_of_two_days(store):
    client = FakeClient()
    for day in (14, 15, 16, 17):
        for hour in range(24):
            go(store, client, at(day, hour))
    assert client.posted == [f"{n}.jpg" for n in store.names]


def test_backup_hour_posts_when_first_job_never_ran(store):
    client = FakeClient()
    assert go(store, client, at(15, 10, 59)) == "posted story-2026-12-15-1"


def test_lock_holds_when_the_marker_is_not_visible_yet(store):
    client = FakeClient()
    store.stale = True
    go(store, client, at(15, 9))
    assert go(store, client, at(15, 10)) == "story-2026-12-15-1 already taken"
    assert len(client.posted) == 1


def test_missed_story_is_not_posted_later(store):
    client = FakeClient()
    go(store, client, at(15, 14, 0))
    go(store, client, at(16, 9, 0))
    assert client.posted == ["story-2026-12-15-2.jpg", "story-2026-12-16-1.jpg"]


def test_simultaneous_calls_post_once(store):
    client = FakeClient()

    async def both():
        await asyncio.gather(*(sc.run(store, client, "s", at(15, 9)) for _ in range(5)))

    asyncio.run(both())
    assert len(client.posted) == 1


def test_failure_is_recorded_and_not_repeated(store):
    client = FakeClient()
    client.fail = True
    assert go(store, client, at(15, 9)).startswith("FAILED")
    go(store, client, at(15, 10))
    assert len(client.posted) == 1
    report = asyncio.run(sc.status(store, "s", at(15, 11)))
    assert report["xatolar"] == ["story-2026-12-15-1"]
    assert report["joylangan"] == [] and report["kutmoqda"] == 5


def test_missing_image_does_not_use_up_the_story(store):
    client = FakeClient()
    store.jpegs = False
    go(store, client, at(15, 9))
    assert not client.posted and not store.markers
    store.jpegs = True
    assert go(store, client, at(15, 10)) == "posted story-2026-12-15-1"


def test_no_queue_file():
    assert "not in the queue" in go(FakeStore([]), FakeClient(), at(15, 9))
