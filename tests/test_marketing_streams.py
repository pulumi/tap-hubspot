"""Tests for the marketing streams, against a fake HubSpot API."""

from __future__ import annotations

import io
import json
import typing as t
from contextlib import redirect_stdout
from urllib.parse import parse_qs, urlparse

import pytest
import requests

from tap_hubspot import client, streams
from tap_hubspot import marketing_streams as ms
from tap_hubspot.client import DAILY_REMAINING_HEADER
from tap_hubspot.tap import TapHubspot

DAY = ms.DAY_MS
# 2026-11-10T00:00:00Z
T0 = 1794268800000
LISTS_SEARCH_PATH = f"/crm/lists/{client.API_VERSION}/search"


def make_list(
    list_id: str,
    processing_type: str = "MANUAL",
    *,
    updated_at: int = T0,
    **properties: str,
) -> dict:
    """Return a list as the lists search returns it."""
    return {
        "listId": list_id,
        "name": f"l{list_id}",
        "processingType": processing_type,
        "updatedAt": ms.ms_to_iso(updated_at),
        "additionalProperties": properties,
    }


def memberships_path(list_id: str) -> str:
    """Return the path of the memberships of a list."""
    return f"/crm/lists/{client.API_VERSION}/{list_id}/memberships"


class FakeHubSpot:
    """Answers the requests of the marketing streams and records each request."""

    def __init__(self) -> None:
        """Start with no data."""
        self.events: list[dict] = []
        self.forms: list[dict] = []
        self.submissions: dict[str, list[dict]] = {}
        # Campaign id: (lastUpdatedTime, groupId).
        self.campaigns: dict[int, tuple[int, int]] = {}
        # Campaign id: type, LOCALTIME_EMAIL if absent.
        self.types: dict[int, str] = {}
        self.lists: list[dict] = []
        self.members: dict[str, list[str]] = {}
        self.fail_on_list: str | None = None
        self.fail_on_campaign: int | None = None
        self.calls: list[tuple[str, dict]] = []
        self.fail_on_window_start: int | None = None
        self.page_size = 2
        self.daily_remaining: int | None = None

    def send(self, request: requests.PreparedRequest, **_: t.Any) -> requests.Response:
        """Return the response for a request, as `requests.Session.send` does."""
        url = urlparse(t.cast("str", request.url))
        query = {k: v[0] for k, v in parse_qs(url.query).items()}
        if request.body:
            query.update(json.loads(request.body))
        self.calls.append((url.path, query))
        body = self._route(url.path, query)
        response = requests.Response()
        response.status_code = 200
        response._content = json.dumps(body).encode()  # noqa: SLF001
        response.request = request
        if self.daily_remaining is not None:
            response.headers[DAILY_REMAINING_HEADER] = str(self.daily_remaining)
        return response

    def _page(self, rows: list, offset: int) -> tuple[list, bool]:
        page = rows[offset : offset + self.page_size]
        return page, offset + self.page_size < len(rows)

    def _route(self, path: str, query: dict) -> dict | list:  # noqa: C901, PLR0911
        offset = int(query.get("offset", 0))
        if path == "/email/public/v1/events":
            start, end = int(query["startTimestamp"]), int(query["endTimestamp"])
            if start == self.fail_on_window_start:
                raise requests.exceptions.ConnectionError("fake outage")  # noqa: EM101, TRY003
            rows = sorted(
                (e for e in self.events if start <= e["created"] < end),
                key=lambda e: e["created"],
                reverse=True,
            )
            page, more = self._page(rows, offset)
            return {"events": page, "hasMore": more, "offset": offset + len(page)}
        if path == "/forms/v2/forms":
            return self.forms
        if path.startswith("/form-integrations/v1/submissions/forms/"):
            form_id = path.rsplit("/", 1)[1]
            rows = self.submissions[form_id]
            after = int(query.get("after", 0))
            page, more = self._page(rows, after)
            paging = {"next": {"after": str(after + len(page))}} if more else None
            return {"results": page, **({"paging": paging} if paging else {})}
        if path == "/email/public/v1/campaigns":
            rows = sorted(
                (
                    {"id": i, "appId": 1, "appName": "Batch", "lastUpdatedTime": lut}
                    for i, (lut, _) in self.campaigns.items()
                ),
                key=lambda c: c["lastUpdatedTime"],
                reverse=True,
            )
            page, more = self._page(rows, offset)
            return {"campaigns": page, "hasMore": more, "offset": offset + len(page)}
        if path.startswith("/email/public/v1/campaigns/"):
            campaign_id = int(path.rsplit("/", 1)[1])
            if campaign_id == self.fail_on_campaign:
                raise requests.exceptions.ConnectionError("fake outage")  # noqa: EM101, TRY003
            group_id = self.campaigns.get(campaign_id, (0, campaign_id))[1]
            return {
                "id": campaign_id,
                "groupId": group_id,
                "type": self.types.get(campaign_id, "LOCALTIME_EMAIL"),
                "name": f"c{campaign_id}",
                "counters": {"sent": 3},
            }
        if path == LISTS_SEARCH_PATH:
            page, more = self._page(self.lists, offset)
            return {"lists": page, "hasMore": more, "offset": offset + len(page)}
        if path.endswith("/memberships"):
            list_id = path.split("/")[-2]
            if list_id == self.fail_on_list:
                raise requests.exceptions.ConnectionError("fake outage")  # noqa: EM101, TRY003
            rows = [
                {"recordId": r, "membershipTimestamp": ms.ms_to_iso(T0)}
                for r in self.members[list_id]
            ]
            after = int(query.get("after", 0))
            page, more = self._page(rows, after)
            paging = {"next": {"after": str(after + len(page))}} if more else None
            return {"results": page, **({"paging": paging} if paging else {})}
        raise AssertionError(path)


@pytest.fixture
def fake(monkeypatch: pytest.MonkeyPatch) -> FakeHubSpot:
    """Send all HTTP requests of the test to a fake HubSpot API."""
    api = FakeHubSpot()
    monkeypatch.setattr(
        requests.Session,
        "send",
        lambda _, req, **kw: api.send(req, **kw),
    )
    monkeypatch.setattr(ms.TimeWindowStream, "page_size", api.page_size)
    monkeypatch.setattr(ms.HubspotStream, "backoff_max_tries", lambda _: 1)
    return api


def run_tap(
    stream_classes: list[type],
    *,
    state: dict | None = None,
    expect_error: bool = False,
    config: dict | None = None,
    catalog: dict | None = None,
) -> tuple[list[dict], list[dict]]:
    """Sync the given streams and return (records, states) from the Singer output."""

    class Tap(TapHubspot):
        def discover_streams(self) -> list:
            return [cls(self) for cls in stream_classes]

    tap = Tap(
        config={"access_token": "x", "start_date": ms.ms_to_iso(T0), **(config or {})},
        state=state or {},
        catalog=catalog,
        setup_mapper=True,
    )
    out = io.StringIO()
    with redirect_stdout(out):
        if expect_error:
            with pytest.raises(Exception):  # noqa: B017, PT011
                tap.sync_all()
        else:
            tap.sync_all()
    messages = [json.loads(line) for line in out.getvalue().splitlines() if line]
    records = [m for m in messages if m["type"] == "RECORD"]
    states = [m["value"] for m in messages if m["type"] == "STATE"]
    return records, states


def bookmark(state: dict, stream: str) -> str | None:
    """Return the bookmark of a stream that keeps a single state entry."""
    return state["bookmarks"].get(stream, {}).get("replication_key_value")


def test_email_events_bookmark_moves_after_each_window(fake: FakeHubSpot) -> None:
    """An interrupted sync continues from the last complete day."""
    # Three events in each of the first three days.
    fake.events = [
        {"id": f"{d}-{i}", "created": T0 + d * DAY + i * 1000, "type": "SENT"}
        for d in range(3)
        for i in range(3)
    ]
    fake.fail_on_window_start = T0 + 2 * DAY

    records, states = run_tap([ms.EmailEventsStream], expect_error=True)

    assert {r["record"]["id"] for r in records} == {
        f"{d}-{i}" for d in range(2) for i in range(3)
    }
    # The last state before the failure keeps the newest event of day 1.
    assert bookmark(states[-1], "email_events") == ms.ms_to_iso(T0 + DAY + 2000)

    fake.fail_on_window_start = None
    records, _ = run_tap([ms.EmailEventsStream], state=states[-1])

    ids = sorted(r["record"]["id"] for r in records)
    # The resumed sync starts at the bookmark, so only the bookmark event repeats.
    assert ids == ["1-2", "2-0", "2-1", "2-2"]


def test_form_submissions_stop_at_bookmark_and_skip_unexportable_forms(
    fake: FakeHubSpot,
) -> None:
    """Paging stops at the bookmark of each form and skips unexportable forms."""
    fake.forms = [
        {"guid": "f-hubspot", "formType": "HUBSPOT"},
        {"guid": "f-facebook", "formType": "FACEBOOK_LEAD_AD"},
        {"guid": "f-captured", "formType": "CAPTURED"},
    ]
    newest_first = [
        {
            "conversionId": f"s{i}",
            "submittedAt": T0 + (10 - i) * DAY,
            "pageUrl": "https://x",
        }
        for i in range(10)
    ]
    fake.submissions = {"f-hubspot": newest_first, "f-captured": newest_first[:1]}
    # The HubSpot form already has everything up to s3 (T0 + 7 days).
    state = {
        "bookmarks": {
            "form_submissions": {
                "partitions": [
                    {
                        "context": {"formId": "f-hubspot"},
                        "replication_key": "submittedAt",
                        "replication_key_value": ms.ms_to_iso(T0 + 7 * DAY),
                    },
                ],
            },
        },
    }

    records, _ = run_tap([ms.FormsStream, ms.FormSubmissionsStream], state=state)

    submissions = [r["record"] for r in records if r["stream"] == "form_submissions"]
    by_form = {
        form: [s["conversionId"] for s in submissions if s["formId"] == form]
        for form in ("f-hubspot", "f-captured")
    }
    assert by_form == {"f-hubspot": ["s0", "s1", "s2", "s3"], "f-captured": ["s0"]}
    assert all(s["pageUrl"] == "https://x" for s in submissions)
    paths = [path for path, _ in fake.calls]
    assert "/form-integrations/v1/submissions/forms/f-facebook" not in paths
    # Pages of 2: s0-s1, s2-s3, then s4-s5 reaches the bookmark and paging stops.
    assert paths.count("/form-integrations/v1/submissions/forms/f-hubspot") == 3


def campaign_detail_ids(fake: FakeHubSpot) -> list[int]:
    """Return the ids of the campaign detail requests, in order."""
    return [
        int(path.rsplit("/", 1)[1])
        for path, _ in fake.calls
        if path.startswith("/email/public/v1/campaigns/")
    ]


def test_campaigns_read_campaigns_with_activity_after_the_bookmark(
    fake: FakeHubSpot,
) -> None:
    """Only campaigns whose last activity is not older than the bookmark are read."""
    fake.campaigns = {
        11: (T0 + 5 * DAY, 11),
        12: (T0 + 4 * DAY, 12),
        13: (T0 + 3 * DAY, 13),
        14: (T0 + 3 * DAY - 1, 14),
        15: (T0, 15),
    }
    state = {
        "bookmarks": {
            "campaigns": {
                "replication_key": "lastUpdatedTime",
                "replication_key_value": ms.ms_to_iso(T0 + 3 * DAY),
            },
        },
    }

    records, states = run_tap([ms.CampaignIdsStream, ms.CampaignsStream], state=state)

    campaigns = [r["record"] for r in records if r["stream"] == "campaigns"]
    assert [c["id"] for c in campaigns] == [11, 12, 13]
    assert campaigns[0]["counters"] == {"sent": 3}
    assert campaigns[0]["lastUpdatedTime"] == ms.ms_to_iso(T0 + 5 * DAY)
    ids = [r["record"]["id"] for r in records if r["stream"] == "campaign_ids"]
    assert ids == [11, 12, 13, 14, 15]
    assert campaign_detail_ids(fake) == [11, 12, 13]
    assert "partitions" not in states[-1]["bookmarks"]["campaigns"]
    assert bookmark(states[-1], "campaigns") == ms.ms_to_iso(T0 + 5 * DAY)


def test_campaigns_read_the_group_campaign_once(fake: FakeHubSpot) -> None:
    """A time zone campaign brings its group campaign, which is read once a sync."""

    class Tap(TapHubspot):
        def discover_streams(self) -> list:
            return [ms.CampaignIdsStream(self), ms.CampaignsStream(self)]

    fake.campaigns = {
        21: (T0 + 3 * DAY, 20),
        22: (T0 + 2 * DAY, 20),
        31: (T0 + DAY, 31),
    }

    records, _ = run_tap([ms.CampaignIdsStream, ms.CampaignsStream])

    campaigns = [r["record"] for r in records if r["stream"] == "campaigns"]
    assert [(c["id"], c["lastUpdatedTime"]) for c in campaigns] == [
        (21, ms.ms_to_iso(T0 + 3 * DAY)),
        (20, ms.ms_to_iso(T0 + 3 * DAY)),
        (22, ms.ms_to_iso(T0 + 2 * DAY)),
        (31, ms.ms_to_iso(T0 + DAY)),
    ]
    assert campaign_detail_ids(fake) == [21, 20, 22, 31]

    # A second sync of the same tap reads again the campaigns at its bookmark.
    tap = Tap(config={"access_token": "x"})
    with redirect_stdout(io.StringIO()):
        tap.sync_all()
        fake.calls = []
        tap.sync_all()
    assert campaign_detail_ids(fake) == [21, 20]


def test_contact_lists_page_with_offset(fake: FakeHubSpot) -> None:
    """The lists search pages with the offset of the previous response."""
    fake.lists = [make_list(str(i)) for i in range(5)]

    records, _ = run_tap([ms.ContactListsStream])

    assert [r["record"]["listId"] for r in records] == ["0", "1", "2", "3", "4"]
    offsets = [q["offset"] for path, q in fake.calls if path == LISTS_SEARCH_PATH]
    assert offsets == [0, 2, 4]


def test_list_memberships_read_changed_static_lists(fake: FakeHubSpot) -> None:
    """Only static lists that changed after their bookmark are read, in full."""
    fake.lists = [
        # Read before, and not changed since.
        make_list("1", hs_last_record_added_at=str(T0 + DAY), hs_list_size="1"),
        # Changed after its bookmark.
        make_list("2", hs_last_record_removed_at=str(T0 + 2 * DAY), hs_list_size="3"),
        make_list("3", "DYNAMIC", hs_list_size="5"),
        # Not read before. Older than the start_date, and without add or remove times.
        make_list("4", "SNAPSHOT", updated_at=T0 - 10 * DAY, hs_list_size="1"),
        make_list("5", hs_last_record_removed_at=str(T0 + DAY), hs_list_size="0"),
    ]
    fake.members = {"2": ["a", "b", "c"], "4": ["d"]}
    fake.fail_on_list = "4"
    state = {
        "bookmarks": {
            "list_memberships": {
                "partitions": [
                    {
                        "context": {"listId": list_id},
                        "replication_key": "membershipsUpdatedAt",
                        "replication_key_value": ms.ms_to_iso(T0 + DAY),
                    }
                    for list_id in ("1", "2")
                ],
            },
        },
    }

    records, states = run_tap(
        [ms.ContactListsStream, ms.ListMembershipsStream],
        state=state,
        expect_error=True,
    )

    members = [r["record"] for r in records if r["stream"] == "list_memberships"]
    assert [(m["listId"], m["recordId"]) for m in members] == [
        ("2", "a"),
        ("2", "b"),
        ("2", "c"),
    ]
    assert {m["membershipsUpdatedAt"] for m in members} == {ms.ms_to_iso(T0 + 2 * DAY)}
    member_calls = [
        (path, q.get("after")) for path, q in fake.calls if "/memberships" in path
    ]
    assert member_calls == [
        (memberships_path("2"), None),
        (memberships_path("2"), "2"),
        (memberships_path("4"), None),
    ]

    # The failed sync kept the bookmark of list 2, so the next sync reads list 4 only.
    fake.fail_on_list = None
    fake.calls = []
    records, states = run_tap(
        [ms.ContactListsStream, ms.ListMembershipsStream],
        state=states[-1],
    )

    members = [r["record"] for r in records if r["stream"] == "list_memberships"]
    assert [(m["listId"], m["recordId"]) for m in members] == [("4", "d")]
    assert [path for path, _ in fake.calls if "/memberships" in path] == [
        memberships_path("4"),
    ]
    partitions = states[-1]["bookmarks"]["list_memberships"]["partitions"]
    assert {p["context"]["listId"]: p["replication_key_value"] for p in partitions} == {
        "1": ms.ms_to_iso(T0 + DAY),
        "2": ms.ms_to_iso(T0 + 2 * DAY),
        "4": ms.ms_to_iso(T0 - 10 * DAY),
    }


def test_sync_stops_below_daily_request_reserve(fake: FakeHubSpot) -> None:
    """The sync stops after the first response below the daily reserve."""
    fake.lists = [make_list(str(i)) for i in range(5)]
    fake.daily_remaining = 999

    records, _ = run_tap(
        [ms.ContactListsStream],
        expect_error=True,
        config={"daily_request_reserve": 1000},
    )

    assert records == []
    assert len(fake.calls) == 1


def test_throttle_spaces_requests(monkeypatch: pytest.MonkeyPatch) -> None:
    """Requests are spaced by 1 / max_requests_per_second."""
    clock = {"now": 100.0}
    sleeps: list[float] = []

    def sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock["now"] += seconds

    monkeypatch.setattr(client.time, "monotonic", lambda: clock["now"])
    monkeypatch.setattr(client.time, "sleep", sleep)
    throttle = client.RequestThrottle()

    for _ in range(3):
        throttle.wait(4)

    assert sleeps == [0.25, 0.25]


def test_crm_streams_use_date_based_urls() -> None:
    """The CRM streams call the date-based API version."""

    class Tap(TapHubspot):
        def discover_streams(self) -> list:
            return []

    tap = Tap(config={"access_token": "x"}, setup_mapper=False)
    base = "https://api.hubapi.com/crm"
    version = client.API_VERSION

    assert streams.OwnersStream(tap).get_url(None) == f"{base}/owners/{version}"
    properties = client.PropertyStream(tap, "contacts")
    assert properties.get_url(None) == f"{base}/properties/{version}/contacts"
    ids = client.IdOnlyObjectStream(tap, "deals")
    assert ids.get_url(None) == f"{base}/objects/{version}/deals"
    assert streams.ContactStream.incremental_path == "/contacts/search"


def test_campaigns_with_a_full_table_catalog_without_group_id(
    fake: FakeHubSpot,
) -> None:
    """A full table catalog reads the campaigns with activity and their groups.

    The group campaign is read also when the catalog does not select `groupId`.
    """
    fake.campaigns = {21: (T0 + DAY, 20)}

    class Tap(TapHubspot):
        def discover_streams(self) -> list:
            return [ms.CampaignIdsStream(self), ms.CampaignsStream(self)]

    catalog = Tap(config={"access_token": "x"}).catalog_dict
    for entry in catalog["streams"]:
        for item in entry["metadata"]:
            if item["breadcrumb"] == []:
                item["metadata"]["selected"] = True
                if entry["tap_stream_id"] == "campaigns":
                    # As discovered before campaigns had a replication key.
                    item["metadata"]["forced-replication-method"] = "FULL_TABLE"
                    item["metadata"].pop("valid-replication-keys", None)
                    item["metadata"].pop("replication-key", None)
                    entry["replication_method"] = "FULL_TABLE"
                    entry.pop("replication_key", None)
            if item["breadcrumb"] == ["properties", "groupId"]:
                item["metadata"]["selected"] = False

    records, _ = run_tap([ms.CampaignIdsStream, ms.CampaignsStream], catalog=catalog)

    campaigns = [r["record"] for r in records if r["stream"] == "campaigns"]
    assert [c["id"] for c in campaigns] == [21, 20]
    assert "groupId" not in campaigns[0]


def test_campaign_ids_stop_at_the_bookmark_when_not_selected(fake: FakeHubSpot) -> None:
    """Without campaign_ids selected, the list stops at the bookmark of campaigns."""
    fake.campaigns = {i: (T0 + i * DAY, i) for i in range(1, 7)}

    class Tap(TapHubspot):
        def discover_streams(self) -> list:
            return [ms.CampaignIdsStream(self), ms.CampaignsStream(self)]

    catalog = Tap(config={"access_token": "x"}).catalog_dict
    for entry in catalog["streams"]:
        for item in entry["metadata"]:
            if item["breadcrumb"] == []:
                item["metadata"]["selected"] = entry["tap_stream_id"] == "campaigns"
    state = {
        "bookmarks": {
            "campaigns": {
                "replication_key": "lastUpdatedTime",
                "replication_key_value": ms.ms_to_iso(T0 + 5 * DAY),
            },
        },
    }

    records, _ = run_tap(
        [ms.CampaignIdsStream, ms.CampaignsStream],
        state=state,
        catalog=catalog,
    )

    assert [r["record"]["id"] for r in records] == [6, 5]
    # Pages of 2: 6-5, then 4-3 passes the bookmark and paging stops.
    assert [path for path, _ in fake.calls].count("/email/public/v1/campaigns") == 2
    assert campaign_detail_ids(fake) == [6, 5]

    # A full table sync of campaigns reads all campaigns.
    for entry in catalog["streams"]:
        if entry["tap_stream_id"] == "campaigns":
            entry["replication_method"] = "FULL_TABLE"
            for item in entry["metadata"]:
                if item["breadcrumb"] == []:
                    item["metadata"]["forced-replication-method"] = "FULL_TABLE"
    fake.calls = []
    records, _ = run_tap(
        [ms.CampaignIdsStream, ms.CampaignsStream],
        state=state,
        catalog=catalog,
    )

    assert [r["record"]["id"] for r in records] == [6, 5, 4, 3, 2, 1]


def test_campaign_ids_without_campaigns(fake: FakeHubSpot) -> None:
    """campaign_ids reads all ids also without the campaigns stream."""
    fake.campaigns = {1: (T0 + DAY, 1), 2: (T0, 2)}

    records, _ = run_tap([ms.CampaignIdsStream])

    assert [r["record"]["id"] for r in records] == [1, 2]


def test_campaigns_read_only_the_group_of_a_send_in_local_time(
    fake: FakeHubSpot,
) -> None:
    """The groupId of an automated email is not a campaign, so it is not read."""
    fake.campaigns = {1: (T0 + DAY, 100), 2: (T0, 200)}
    fake.types = {1: "AUTOMATED_EMAIL", 2: "LOCALTIME_EMAIL"}

    records, _ = run_tap([ms.CampaignIdsStream, ms.CampaignsStream])

    assert campaign_detail_ids(fake) == [1, 2, 200]
    assert [r["record"]["id"] for r in records if r["stream"] == "campaigns"] == [
        1,
        2,
        200,
    ]


def test_campaign_ids_alone_leave_the_campaigns_state(fake: FakeHubSpot) -> None:
    """With only campaign_ids selected, the tap writes no state for campaigns."""
    fake.campaigns = {1: (T0 + DAY, 1), 2: (T0, 2)}

    class Tap(TapHubspot):
        def discover_streams(self) -> list:
            return [ms.CampaignIdsStream(self), ms.CampaignsStream(self)]

    catalog = Tap(config={"access_token": "x"}).catalog_dict
    for entry in catalog["streams"]:
        for item in entry["metadata"]:
            if item["breadcrumb"] == []:
                item["metadata"]["selected"] = entry["tap_stream_id"] == "campaign_ids"

    records, states = run_tap(
        [ms.CampaignIdsStream, ms.CampaignsStream],
        catalog=catalog,
    )

    assert [r["record"]["id"] for r in records] == [1, 2]
    assert campaign_detail_ids(fake) == []
    assert not states[-1]["bookmarks"].get("campaigns")


def test_campaigns_keep_the_bookmark_when_the_sync_stops(fake: FakeHubSpot) -> None:
    """A sync that stops before the end does not move the bookmark of campaigns.

    The list is newest first, so the campaigns that were read are newer than the
    ones that were not. The next sync reads all of them again.
    """
    fake.campaigns = {i: (T0 + i * DAY, i) for i in range(1, 5)}
    fake.fail_on_campaign = 2
    bookmark = ms.ms_to_iso(T0)
    state = {
        "bookmarks": {
            "campaigns": {
                "replication_key": "lastUpdatedTime",
                "replication_key_value": bookmark,
            },
        },
    }

    records, states = run_tap(
        [ms.CampaignIdsStream, ms.CampaignsStream],
        state=state,
        expect_error=True,
    )

    assert [r["record"]["id"] for r in records if r["stream"] == "campaigns"] == [4, 3]
    assert all(
        s["bookmarks"]["campaigns"].get("replication_key_value") == bookmark
        for s in states
    )
