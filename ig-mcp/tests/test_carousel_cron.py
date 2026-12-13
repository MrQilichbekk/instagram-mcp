"""Tests for the scheduled carousel posting."""

import asyncio
from datetime import datetime
from types import SimpleNamespace

import pytest

from src import carousel_cron as cc


def at(day, hour, minute=30):
    return datetime(2026, 12, day, hour, minute, tzinfo=cc.TASHKENT)


class FakeStore:
    base_url = "https://blob.example.com"

    def __init__(self, posts, otkaz=()):
        self.queue = {"postlar": posts, "otkaz": list(otkaz)}
        self.markers = set()
        self.jpegs = True

    async def list(self, prefix):
        if prefix == "holat/":
            return [{"pathname": m} for m in self.markers]
        return [
            {"url": "old", "uploadedAt": "2026-12-01T00:00:00.000Z"},
            {"url": "new", "uploadedAt": "2026-12-02T00:00:00.000Z"},
        ]

    async def read_json(self, url):
        assert url == "new"
        return self.queue

    async def create(self, pathname, data):
        if pathname in self.markers:
            return False
        self.markers.add(pathname)
        return True

    async def is_jpeg(self, url):
        return self.jpegs


class FakeClient:
    def __init__(self):
        self.live, self.posted, self.now = [], [], None
        self.fail = self.lose_answer = False

    async def get_media_posts(self, limit):
        return self.live

    async def publish_media(self, request):
        assert len(request.image_urls) == 8
        if self.fail:
            raise RuntimeError("down")
        self.posted.append(request.caption)
        self.live.insert(0, SimpleNamespace(caption=request.caption, timestamp=self.now))
        if self.lose_answer:
            raise TimeoutError
        return SimpleNamespace(id=str(len(self.posted)))


def posts(*names, **dates):
    return [
        {"nom": n, "rasmlar": 8, "matn": f"{n} matni\n", **({"sana_dan": dates[n]} if n in dates else {})}
        for n in names
    ]


@pytest.fixture
def client():
    return FakeClient()


def go(store, client, when):
    client.now = when
    return asyncio.run(cc.run(store, client, "s", when))


def test_posts_two_a_day_in_order_and_backup_runs_do_nothing(client):
    store = FakeStore(posts("a", "b", "c"))
    for day, hour in [(14, 12), (14, 14), (14, 19), (14, 21), (15, 12)]:
        go(store, client, at(day, hour))
    assert client.posted == ["a matni", "b matni", "c matni"]
    assert go(store, client, at(15, 19)) == "nothing to post"


def test_does_nothing_outside_hours_or_in_switched_off_slot(client):
    store = FakeStore(posts("a"), otkaz=["2026-12-13-19"])
    assert go(store, client, at(13, 10)) == "outside posting hours"
    go(store, client, at(13, 19))
    go(store, client, at(13, 21))
    assert client.posted == []


def test_simultaneous_calls_post_once(client):
    store = FakeStore(posts("a", "b"))
    client.now = at(14, 12)

    async def both():
        await asyncio.gather(*(cc.run(store, client, "s", at(14, 12)) for _ in range(5)))

    asyncio.run(both())
    assert client.posted == ["a matni"]


def test_dated_item_waits_then_goes_first(client):
    store = FakeStore(posts("d", "a", "b", d="2026-12-15"))
    go(store, client, at(14, 12))
    go(store, client, at(15, 12))
    assert client.posted == ["a matni", "d matni"]


def test_failed_run_is_retried_two_hours_later(client):
    store = FakeStore(posts("a"))
    client.fail = True
    assert go(store, client, at(14, 12)).startswith("FAILED a")
    client.fail = False
    assert go(store, client, at(14, 14)) == "posted a"


def test_lost_answer_is_not_posted_twice(client):
    store = FakeStore(posts("a", "b"))
    client.lose_answer = True
    go(store, client, at(14, 12))
    client.lose_answer = False
    assert "already posted" in go(store, client, at(14, 14))
    go(store, client, at(14, 19))
    assert client.posted == ["a matni", "b matni"]


def test_broken_item_is_skipped_after_two_failures(client):
    store = FakeStore(posts("a", "b"))
    store.jpegs = False
    go(store, client, at(14, 12))
    go(store, client, at(14, 14))
    store.jpegs = True
    assert go(store, client, at(14, 19)) == "posted b"


def test_deleted_or_edited_post_does_not_come_back(client):
    store = FakeStore(posts("a", "b"))
    go(store, client, at(14, 12))
    client.live.clear()
    assert go(store, client, at(14, 19)) == "posted b"


def test_status_posts_nothing(client):
    store = FakeStore(posts("a", "b"))
    report = asyncio.run(cc.status(store, client, "s"))
    assert report["kutmoqda"] == 2 and report["qulf_ishlaydi"]
    assert client.posted == []
