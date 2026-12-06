"""Streams for the HubSpot marketing APIs: email events, campaigns, forms and lists.

Most of these endpoints are legacy v1 APIs that have no date-based replacement yet.
"""

from __future__ import annotations

import datetime
import sys
import typing as t

from singer_sdk import typing as th
from singer_sdk.streams.core import REPLICATION_INCREMENTAL

from tap_hubspot.client import HubspotStream, crm_url_base

if sys.version_info >= (3, 12):
    from typing import override
else:
    from typing_extensions import override

if t.TYPE_CHECKING:
    import requests
    from singer_sdk.helpers.types import Context, Record

DAY_MS = 24 * 60 * 60 * 1000

# The submissions API returns HTTP 400 "Submissions can't be exported for this form"
# for these form types.
UNEXPORTABLE_FORM_TYPES = frozenset(
    {"FACEBOOK_LEAD_AD", "MEETING", "DOCUMENT", "BLOG_COMMENT"},
)

# Lists whose members change only when a person or a workflow adds or removes them.
STATIC_LIST_TYPES = frozenset({"MANUAL", "SNAPSHOT"})


def ms_to_iso(value: int | None) -> str | None:
    """Convert epoch milliseconds to an ISO 8601 UTC timestamp.

    The fixed millisecond precision keeps bookmark values comparable as strings.
    """
    if value is None:
        return None
    return datetime.datetime.fromtimestamp(
        value / 1000,
        tz=datetime.timezone.utc,
    ).isoformat(timespec="milliseconds")


def to_ms(value: datetime.datetime) -> int:
    """Convert a datetime to epoch milliseconds."""
    return int(value.timestamp() * 1000)


class LegacyEmailStream(HubspotStream):
    """Base for the legacy email APIs, which page with `offset` and `hasMore`."""

    @override
    @property
    def url_base(self) -> str:
        return "https://api.hubapi.com/email/public/v1"

    @override
    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any,
    ) -> t.Any:
        data = response.json()
        return data.get("offset") if data.get("hasMore") else None


class TimeWindowStream(LegacyEmailStream):
    """Reads the API one time window at a time, from old to new.

    The API returns each window newest first, so the stream is not sorted. The
    bookmark moves at the end of each window: an interrupted sync continues from
    the last complete window instead of from the start of the sync.
    """

    replication_method = REPLICATION_INCREMENTAL
    is_sorted = False
    window_ms = DAY_MS
    page_size = 1000

    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:  # noqa: D107
        super().__init__(*args, **kwargs)
        self._window = (0, 0)

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict[str, t.Any]:
        params: dict[str, t.Any] = {
            "startTimestamp": self._window[0],
            "endTimestamp": self._window[1],
            "limit": self.page_size,
        }
        if next_page_token:
            params["offset"] = next_page_token
        return params

    @override
    def request_records(self, context: Context | None) -> t.Iterable[dict]:
        start = self.get_starting_timestamp(context)
        if start is None:
            msg = f"Stream '{self.name}' needs a start_date or a bookmark."
            raise ValueError(msg)
        start_ms = to_ms(start)
        end_ms = to_ms(datetime.datetime.now(datetime.timezone.utc))
        while start_ms < end_ms:
            self._window = (start_ms, min(start_ms + self.window_ms, end_ms))
            yield from super().request_records(context)
            # All records of the window are processed when the generator resumes.
            self.finalize_state_progress_markers(self.get_context_state(context))
            start_ms = self._window[1]

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record:
        key = t.cast("str", self.replication_key)
        row[key] = ms_to_iso(row.get(key))
        return row


class EmailEventsStream(TimeWindowStream):
    """https://legacydocs.hubspot.com/docs/methods/email/get_events.

    Nested timestamps (`causedBy.created`, `sentBy.created`, ...) stay in epoch
    milliseconds, as the API sends them.
    """

    name = "email_events"
    path = "/events"
    primary_keys = ("id",)
    replication_key = "created"
    records_jsonpath = "$.events[*]"

    _reference = th.ObjectType(
        th.Property("id", th.StringType),
        th.Property("created", th.IntegerType),
    )

    schema = th.PropertiesList(
        th.Property("id", th.StringType),
        th.Property("created", th.DateTimeType),
        th.Property("type", th.StringType),
        th.Property("recipient", th.StringType),
        th.Property("emailCampaignId", th.IntegerType),
        th.Property("emailCampaignGroupId", th.IntegerType),
        th.Property("portalId", th.IntegerType),
        th.Property("appId", th.IntegerType),
        th.Property("appName", th.StringType),
        th.Property("sentBy", _reference),
        th.Property("causedBy", _reference),
        th.Property("obsoletedBy", _reference),
        th.Property("filteredEvent", th.BooleanType),
        th.Property("smtpId", th.StringType),
        th.Property("hmid", th.StringType),
        th.Property("subject", th.StringType),
        th.Property("from", th.StringType),
        th.Property("replyTo", th.ArrayType(th.StringType)),
        th.Property("cc", th.ArrayType(th.StringType)),
        th.Property("bcc", th.ArrayType(th.StringType)),
        th.Property("response", th.StringType),
        th.Property("attempt", th.IntegerType),
        th.Property("status", th.StringType),
        th.Property("category", th.StringType),
        th.Property("bounced", th.BooleanType),
        th.Property("impactedByGlobalBounce", th.BooleanType),
        th.Property("dropReason", th.StringType),
        th.Property("dropMessage", th.StringType),
        th.Property("suppressedReason", th.StringType),
        th.Property("suppressedMessage", th.StringType),
        th.Property("franklinResponseType", th.StringType),
        th.Property("url", th.StringType),
        th.Property("linkId", th.IntegerType),
        th.Property("linkIdV2", th.StringType),
        th.Property("referer", th.StringType),
        th.Property("userAgent", th.StringType),
        th.Property("ipAddress", th.StringType),
        th.Property("deviceType", th.StringType),
        th.Property("duration", th.IntegerType),
        th.Property(
            "browser",
            th.ObjectType(
                th.Property("name", th.StringType),
                th.Property("family", th.StringType),
                th.Property("producer", th.StringType),
                th.Property("producerUrl", th.StringType),
                th.Property("type", th.StringType),
                th.Property("url", th.StringType),
                th.Property("version", th.ArrayType(th.StringType)),
            ),
        ),
        th.Property(
            "location",
            th.ObjectType(
                th.Property("city", th.StringType),
                th.Property("state", th.StringType),
                th.Property("country", th.StringType),
                th.Property("zipcode", th.StringType),
                th.Property("latitude", th.NumberType),
                th.Property("longitude", th.NumberType),
            ),
        ),
        th.Property("source", th.StringType),
        th.Property("sourceId", th.StringType),
        th.Property("portalSubscriptionStatus", th.StringType),
        th.Property("requestedBy", th.StringType),
        th.Property("requestedByUserId", th.IntegerType),
        th.Property("user", th.StringType),
        th.Property(
            "subscriptions",
            th.ArrayType(
                th.ObjectType(
                    th.Property("id", th.IntegerType),
                    th.Property("status", th.StringType),
                    th.Property(
                        "legalBasisChange",
                        th.ObjectType(
                            th.Property("legalBasisType", th.StringType),
                            th.Property("legalBasisExplanation", th.StringType),
                            th.Property("optState", th.StringType),
                        ),
                    ),
                ),
            ),
        ),
    ).to_dict()


class SubscriptionChangesStream(TimeWindowStream):
    """https://legacydocs.hubspot.com/docs/methods/email/get_subscriptions_timeline."""

    name = "subscription_changes"
    path = "/subscriptions/timeline"
    primary_keys = ("timestamp", "portalId", "recipient")
    replication_key = "timestamp"
    records_jsonpath = "$.timeline[*]"

    schema = th.PropertiesList(
        th.Property("timestamp", th.DateTimeType),
        th.Property("portalId", th.IntegerType),
        th.Property("recipient", th.StringType),
        th.Property("normalizedEmailId", th.StringType),
        th.Property(
            "changes",
            th.ArrayType(
                th.ObjectType(
                    th.Property("timestamp", th.IntegerType),
                    th.Property("portalId", th.IntegerType),
                    th.Property("subscriptionId", th.IntegerType),
                    th.Property("change", th.StringType),
                    th.Property("changeType", th.StringType),
                    th.Property("source", th.StringType),
                    th.Property(
                        "causedByEvent",
                        th.ObjectType(
                            th.Property("id", th.StringType),
                            th.Property("created", th.IntegerType),
                        ),
                    ),
                ),
            ),
        ),
    ).to_dict()


class CampaignIdsStream(LegacyEmailStream):
    """https://developers.hubspot.com/docs/api-reference/legacy/reporting/email-analytics/campaigns/get-email-public-v1-campaigns.

    Parent of `campaigns`: the ids of the campaigns with activity, with the time of
    their last activity (`lastUpdatedTime`), most recent activity first. Only the
    campaigns at or after the bookmark of `campaigns` start a `campaigns` sync. When
    this stream itself is not selected, it stops at that bookmark.
    """

    name = "campaign_ids"
    path = "/campaigns"
    primary_keys = ("id",)
    records_jsonpath = "$.campaigns[*]"

    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),
        th.Property("groupId", th.IntegerType),
        th.Property("appId", th.IntegerType),
        th.Property("appName", th.StringType),
        th.Property("lastUpdatedTime", th.IntegerType),
    ).to_dict()

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict[str, t.Any]:
        params: dict[str, t.Any] = {"limit": 1000}
        if next_page_token:
            params["offset"] = next_page_token
        return params

    _sync_cutoff_ms: int | None = None

    def _cutoff_ms(self) -> int | None:
        """Return the bookmark of `campaigns`, or the start_date, if it is later.

        None when `campaigns` is not selected.
        """
        if not self.child_streams or not self.child_streams[0].selected:
            return None
        campaigns = self.child_streams[0]
        # The SDK writes the starting value of `campaigns` when it syncs the stream.
        # Write it now, with the same rules: none for a full table sync or for a
        # bookmark of another replication key, and not before the start_date.
        campaigns._write_starting_replication_value(None)  # noqa: SLF001
        start = campaigns.get_starting_timestamp(None)
        return to_ms(start) if start else None

    @override
    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any,
    ) -> t.Any:
        rows = response.json().get("campaigns") or []
        # A selected stream reads all campaigns.
        cutoff_ms = None if self.selected else self._sync_cutoff_ms
        if cutoff_ms is not None and rows and rows[-1]["lastUpdatedTime"] < cutoff_ms:
            return None
        return super().get_next_page_token(response, previous_token)

    @override
    def generate_child_contexts(
        self,
        record: Record,
        context: Context | None,
    ) -> t.Iterable[Context | None]:
        cutoff_ms = self._sync_cutoff_ms
        if cutoff_ms is None or record["lastUpdatedTime"] >= cutoff_ms:
            yield self.get_child_context(record, context)

    @override
    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        for campaigns in self.child_streams:
            t.cast("CampaignsStream", campaigns).read_ids.clear()
        self._sync_cutoff_ms = self._cutoff_ms()
        yield from super().get_records(context)

    @override
    def get_child_context(self, record: Record, context: Context | None) -> dict:
        return {
            "campaign_id": record["id"],
            "lastUpdatedTime": record["lastUpdatedTime"],
        }


# The campaign type of a send in local time.
LOCAL_TIME = "LOCALTIME_EMAIL"


class CampaignsStream(LegacyEmailStream):
    """https://legacydocs.hubspot.com/docs/methods/email/get_campaign_data.

    Reads the campaigns of `campaign_ids` whose last activity is not older than the
    bookmark. A send in local time has a campaign for each time zone, and a group
    campaign (`groupId`) whose counters are the sums of theirs. The activity is on
    the time zone campaigns only, so the group campaign is read with them. For
    other types, `groupId` is not always a campaign (automated emails), so it is
    not read.
    """

    name = "campaigns"
    parent_stream_type = CampaignIdsStream
    path = "/campaigns/{campaign_id}"
    primary_keys = ("id",)
    replication_key = "lastUpdatedTime"
    is_sorted = False
    records_jsonpath = "$"
    # One state entry instead of one per campaign.
    state_partitioning_keys = ()

    def __init__(self, *args: t.Any, **kwargs: t.Any) -> None:  # noqa: D107
        super().__init__(*args, **kwargs)
        # The campaigns read in this sync: a group campaign has many time zone
        # campaigns.
        self.read_ids: set[int] = set()

    schema = th.PropertiesList(
        th.Property("id", th.IntegerType),
        th.Property("groupId", th.IntegerType),
        th.Property("appId", th.IntegerType),
        th.Property("appName", th.StringType),
        th.Property("contentId", th.IntegerType),
        th.Property("name", th.StringType),
        th.Property("subject", th.StringType),
        th.Property("type", th.StringType),
        th.Property("subType", th.StringType),
        th.Property("processingState", th.StringType),
        th.Property("numIncluded", th.IntegerType),
        th.Property("numQueued", th.IntegerType),
        th.Property("scheduledAt", th.IntegerType),
        th.Property("lastProcessingStartedAt", th.IntegerType),
        th.Property("lastProcessingFinishedAt", th.IntegerType),
        th.Property("lastProcessingStateChangeAt", th.IntegerType),
        th.Property("counters", th.ObjectType(additional_properties=th.IntegerType)),
        th.Property(
            "lastUpdatedTime",
            th.DateTimeType,
            description=(
                "Last activity of the campaign. For the group campaign of a send "
                "in local time, the last activity of the time zone campaign that "
                "it was read with."
            ),
        ),
    ).to_dict()

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict[str, t.Any]:
        return {}

    @override
    def get_records(self, context: Context | None) -> t.Iterable[dict]:
        context = t.cast("Context", context)
        start = self.get_starting_timestamp(context)
        if start is not None and context["lastUpdatedTime"] < to_ms(start):
            return
        if context["campaign_id"] in self.read_ids:
            return
        self.read_ids.add(context["campaign_id"])
        for record in super().get_records(context):
            # Before the yield: the SDK removes deselected properties from the record.
            group_id = (
                record.get("groupId") if record.get("type") == LOCAL_TIME else None
            )
            yield record
            if group_id is not None and group_id not in self.read_ids:
                yield from self.get_records({**context, "campaign_id": group_id})

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record:
        context = t.cast("Context", context)
        row["lastUpdatedTime"] = ms_to_iso(context["lastUpdatedTime"])
        return row


class FormsStream(HubspotStream):
    """https://legacydocs.hubspot.com/docs/methods/forms/v2/get_forms.

    Timestamps stay in epoch milliseconds, as the API sends them.
    """

    name = "forms"
    path = "/forms/v2/forms"
    primary_keys = ("guid",)
    records_jsonpath = "$[*]"

    schema = th.PropertiesList(
        th.Property("guid", th.StringType),
        th.Property("name", th.StringType),
        th.Property("formType", th.StringType),
        th.Property("portalId", th.IntegerType),
        th.Property("businessUnitId", th.IntegerType),
        th.Property("createdAt", th.IntegerType),
        th.Property("updatedAt", th.IntegerType),
        th.Property("internalUpdatedAt", th.IntegerType),
        th.Property("deletedAt", th.IntegerType),
        th.Property("publishAt", th.IntegerType),
        th.Property("unpublishAt", th.IntegerType),
        th.Property("publishedAt", th.IntegerType),
        th.Property("isPublished", th.BooleanType),
        th.Property("action", th.StringType),
        th.Property("method", th.StringType),
        th.Property("redirect", th.StringType),
        th.Property("submitText", th.StringType),
        th.Property("inlineMessage", th.StringType),
        th.Property("thankYouMessageJson", th.StringType),
        th.Property("notifyRecipients", th.StringType),
        th.Property("followUpId", th.StringType),
        th.Property("leadNurturingCampaignId", th.StringType),
        th.Property("campaignGuid", th.StringType),
        th.Property("migratedFrom", th.StringType),
        th.Property("parentId", th.IntegerType),
        th.Property("editVersion", th.IntegerType),
        th.Property("embedVersion", th.StringType),
        th.Property("captchaEnabled", th.BooleanType),
        th.Property("captchaVersion", th.StringType),
        th.Property("cloneable", th.BooleanType),
        th.Property("editable", th.BooleanType),
        th.Property("deletable", th.BooleanType),
        th.Property("enrichable", th.BooleanType),
        th.Property("createMarketableContact", th.BooleanType),
        th.Property("alwaysCreateNewCompany", th.BooleanType),
        th.Property("ignoreCurrentValues", th.BooleanType),
        th.Property("processDeal", th.BooleanType),
        th.Property("spamNotificationsEnabled", th.BooleanType),
        th.Property("spamNotificationsRecipients", th.StringType),
        th.Property("cssClass", th.StringType),
        th.Property("style", th.StringType),
        th.Property("themeName", th.StringType),
        th.Property("themeColor", th.StringType),
        th.Property("performableHtml", th.StringType),
        th.Property("portableKey", th.StringType),
        th.Property("customUid", th.StringType),
        th.Property("tmsId", th.StringType),
        th.Property("formFieldGroups", th.ArrayType(th.ObjectType())),
        th.Property(
            "metaData",
            th.ArrayType(
                th.ObjectType(
                    th.Property("name", th.StringType),
                    th.Property("value", th.StringType),
                ),
            ),
        ),
        th.Property("selectedExternalOptions", th.ArrayType(th.ObjectType())),
    ).to_dict()

    @override
    @property
    def url_base(self) -> str:
        return "https://api.hubapi.com"

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict[str, t.Any]:
        # Without formTypes the API returns HUBSPOT forms only.
        return {"formTypes": "ALL"}

    @override
    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any,
    ) -> t.Any:
        return None

    @override
    def generate_child_contexts(
        self,
        record: Record,
        context: Context | None,
    ) -> t.Iterable[Context | None]:
        if record.get("formType") not in UNEXPORTABLE_FORM_TYPES:
            # The SDK copies this key into each submission record.
            yield {"formId": record["guid"]}


class FormSubmissionsStream(HubspotStream):
    """https://legacydocs.hubspot.com/docs/methods/forms/get-submissions-for-a-form.

    The API returns submissions newest first, so a sync stops at the first page
    that reaches the bookmark of the form.
    """

    name = "form_submissions"
    parent_stream_type = FormsStream
    path = "/form-integrations/v1/submissions/forms/{formId}"
    primary_keys = ("conversionId",)
    replication_key = "submittedAt"
    replication_method = REPLICATION_INCREMENTAL
    is_sorted = False
    records_jsonpath = "$.results[*]"

    schema = th.PropertiesList(
        th.Property("conversionId", th.StringType),
        th.Property("formId", th.StringType),
        th.Property("submittedAt", th.DateTimeType),
        th.Property("pageUrl", th.StringType),
        th.Property(
            "values",
            th.ArrayType(
                th.ObjectType(
                    th.Property("name", th.StringType),
                    th.Property("value", th.StringType),
                    th.Property("objectTypeId", th.StringType),
                ),
            ),
        ),
    ).to_dict()

    @override
    @property
    def url_base(self) -> str:
        return "https://api.hubapi.com"

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict[str, t.Any]:
        params: dict[str, t.Any] = {"limit": 50}
        if next_page_token:
            params["after"] = next_page_token
        return params

    def _start_ms(self, context: Context | None) -> int | None:
        start = self.get_starting_timestamp(context)
        return to_ms(start) if start else None

    @override
    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any,
    ) -> t.Any:
        data = response.json()
        results = data.get("results") or []
        start_ms = self._start_ms(self.context)
        if start_ms is not None and results and results[-1]["submittedAt"] < start_ms:
            return None
        return data.get("paging", {}).get("next", {}).get("after")

    @override
    def post_process(
        self,
        row: Record,
        context: Context | None = None,
    ) -> Record | None:
        start_ms = self._start_ms(context)
        if start_ms is not None and row["submittedAt"] < start_ms:
            return None
        row["submittedAt"] = ms_to_iso(row["submittedAt"])
        return row


class ContactListsStream(HubspotStream):
    """https://developers.hubspot.com/docs/api-reference/latest/crm/lists/search/search-lists.

    Lists of every object type. The search endpoint stops at 10,000 lists and
    returns HTTP 400 after that.
    """

    name = "contact_lists"
    path = "/search"
    http_method = "POST"
    primary_keys = ("listId",)
    records_jsonpath = "$.lists[*]"

    schema = th.PropertiesList(
        th.Property("listId", th.StringType),
        th.Property("name", th.StringType),
        th.Property("objectTypeId", th.StringType),
        th.Property("processingType", th.StringType),
        th.Property("processingStatus", th.StringType),
        th.Property("listVersion", th.IntegerType),
        th.Property("createdAt", th.DateTimeType),
        th.Property("updatedAt", th.DateTimeType),
        th.Property("filtersUpdatedAt", th.DateTimeType),
        th.Property("deletedAt", th.DateTimeType),
        th.Property("createdById", th.StringType),
        th.Property("updatedById", th.StringType),
        th.Property("additionalProperties", th.ObjectType()),
        th.Property(
            "membershipsUpdatedAt",
            th.DateTimeType,
            description="Last change of the list or of its members",
        ),
    ).to_dict()

    @override
    @property
    def url_base(self) -> str:
        return crm_url_base("lists")

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict[str, t.Any]:
        return {}

    @override
    def prepare_request_payload(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict | None:
        return {"count": 500, "offset": next_page_token or 0}

    @override
    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any,
    ) -> t.Any:
        data = response.json()
        return data.get("offset") if data.get("hasMore") else None

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record:
        props = row.get("additionalProperties") or {}
        changes = [
            int(props[key])
            for key in ("hs_last_record_added_at", "hs_last_record_removed_at")
            if props.get(key)
        ]
        updated_at = to_ms(datetime.datetime.fromisoformat(row["updatedAt"]))
        row["membershipsUpdatedAt"] = ms_to_iso(max([updated_at, *changes]))
        return row

    @override
    def generate_child_contexts(
        self,
        record: Record,
        context: Context | None,
    ) -> t.Iterable[Context | None]:
        size = (record.get("additionalProperties") or {}).get("hs_list_size")
        if record["processingType"] in STATIC_LIST_TYPES and size != "0":
            yield {
                "listId": record["listId"],
                "membershipsUpdatedAt": record["membershipsUpdatedAt"],
            }


class ListMembershipsStream(HubspotStream):
    """https://developers.hubspot.com/docs/api-reference/latest/crm/lists/memberships/get-memberships-by-id.

    Members of the static lists (MANUAL and SNAPSHOT). The members of a dynamic list
    follow from its filters, and a read of them can take many more requests.

    The stream reads all members of a list again when the `membershipsUpdatedAt` of
    the list is newer than the bookmark of the list. The current members of a list
    are the rows with the `membershipsUpdatedAt` that `contact_lists` has for the
    list. The stream does not read empty lists, so an empty list has no such rows.
    """

    name = "list_memberships"
    parent_stream_type = ContactListsStream
    path = "/{listId}/memberships"
    primary_keys = ("listId", "membershipsUpdatedAt", "recordId")
    replication_key = "membershipsUpdatedAt"
    replication_method = REPLICATION_INCREMENTAL
    is_sorted = False
    # One bookmark for each list.
    state_partitioning_keys = ("listId",)
    records_jsonpath = "$.results[*]"

    schema = th.PropertiesList(
        th.Property("listId", th.StringType),
        th.Property("recordId", th.StringType),
        th.Property("membershipTimestamp", th.DateTimeType),
        th.Property("membershipsUpdatedAt", th.DateTimeType),
    ).to_dict()

    @override
    @property
    def url_base(self) -> str:
        return crm_url_base("lists")

    @override
    def get_url_params(
        self,
        context: Context | None,
        next_page_token: t.Any,
    ) -> dict[str, t.Any]:
        # The API returns at most 250 members in a page.
        params: dict[str, t.Any] = {"limit": 250}
        if next_page_token:
            params["after"] = next_page_token
        return params

    @override
    def get_next_page_token(
        self,
        response: requests.Response,
        previous_token: t.Any,
    ) -> t.Any:
        return response.json().get("paging", {}).get("next", {}).get("after")

    @override
    def request_records(self, context: Context | None) -> t.Iterable[dict]:
        context = t.cast("Context", context)
        # The bookmark from the state: the SDK raises the starting value to the
        # start_date, which would skip the lists that did not change since then.
        state = self.get_context_state(context)
        bookmark = state.get("replication_key_value")
        if bookmark is not None and context["membershipsUpdatedAt"] <= bookmark:
            return
        yield from super().request_records(context)
        # All members of the list are processed when the generator resumes.
        self.finalize_state_progress_markers(state)

    @override
    def post_process(self, row: Record, context: Context | None = None) -> Record:
        context = t.cast("Context", context)
        row["listId"] = context["listId"]
        row["membershipsUpdatedAt"] = context["membershipsUpdatedAt"]
        return row
