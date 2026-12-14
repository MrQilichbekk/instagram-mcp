"""Tests for publishing stories and trial reels."""

import asyncio
from types import SimpleNamespace

import pytest

from src.instagram_client import InstagramClient
from src.models.instagram_models import PublishMediaRequest

IMG = "https://example.com/a.jpg"
VID = "https://example.com/a.mp4"


def publish(**kwargs):
    """Run publish_media against a fake API; return the calls it made."""
    client = InstagramClient.__new__(InstagramClient)
    client.settings = SimpleNamespace(instagram_business_account_id="1")
    calls = []

    async def request(method, endpoint, *, data=None, **_):
        calls.append((endpoint, data))
        return {"id": "9"}

    async def wait(container_id):
        calls.append(("wait", container_id))

    async def ratio(url):
        calls.append(("ratio", url))

    client._make_request = request
    client._wait_for_container = wait
    client._validate_image_aspect_ratio = ratio
    asyncio.run(client.publish_media(PublishMediaRequest(**kwargs)))
    return calls


@pytest.mark.parametrize("field,url", [("image_url", IMG), ("video_url", VID)])
def test_story(field, url):
    assert publish(story=True, **{field: url}) == [
        ("1/media", {"media_type": "STORIES", field: url}),
        ("wait", "9"),
        ("1/media_publish", {"creation_id": "9"}),
    ]


def test_trial_reel():
    data = publish(video_url=VID, trial=True, caption="x")[0][1]
    assert data == {
        "caption": "x",
        "video_url": VID,
        "media_type": "REELS",
        "trial_params": {"graduation_strategy": "MANUAL"},
    }


def test_normal_reel_is_not_a_trial():
    assert "trial_params" not in publish(video_url=VID)[0][1]


def test_normal_image_still_checked():
    assert publish(image_url=IMG)[0] == ("ratio", IMG)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"trial": True, "image_url": IMG},
        {"trial": True, "story": True, "video_url": VID},
        {"story": True},
        {"story": True, "image_url": IMG, "video_url": VID},
        {"story": True, "image_urls": [IMG, IMG]},
        {"story": True, "image_url": IMG, "caption": "x"},
        {"trial": True, "video_url": VID, "trial_graduation": "AUTO"},
    ],
)
def test_bad_combinations_are_refused(kwargs):
    with pytest.raises(ValueError):
        PublishMediaRequest(**kwargs)


def test_ai_label_only_when_asked():
    data = publish(video_url=VID, trial=True, ai_generated=True)[0][1]
    assert data["is_ai_generated"] is True
    assert "is_ai_generated" not in publish(video_url=VID)[0][1]
