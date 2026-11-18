"""Official MID SOAP discovery uses the existing routed, retried transport."""

from datetime import date
from xml.etree import ElementTree as ET

import pytest
import requests

from fred_pipeline.ecb_eligible_assets import ECBMIDClient, ECBReleaseValidationError


def search_response(*rows, error="", count=None):
    body = "".join(
        f"<results><releaseType>EligibleAssetsList</releaseType>"
        f"<releaseTitle>List of eligible marketable assets</releaseTitle>"
        f"<publicationDate>{day} 17:56:20</publicationDate>"
        f"<linkToPublication>{url}</linkToPublication></results>"
        for day, url in rows
    )
    return (
        "<Envelope><Body><searchReleasesResponse>"
        + body
        + f"<resultsCount>{len(rows) if count is None else count}</resultsCount>"
        + f"<errorOutput>{error}</errorOutput>"
        + "</searchReleasesResponse></Body></Envelope>"
    ).encode()


class Session:
    def __init__(self, payloads):
        self.payloads = iter(payloads)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append((url, kwargs))
        response = requests.Response()
        response.status_code, response._content = next(self.payloads)
        return response


def test_soap_search_sorts_metadata_and_uses_existing_session():
    session = Session(
        [
            (
                200,
                search_response(
                    ("17/11/2026", "https://example/rel/17.xml"),
                    ("16/11/2026", "http://example/rel/16.xml"),
                ),
            )
        ]
    )
    client = ECBMIDClient(
        base_url="https://example", session=session, rate_limit_per_minute=0
    )
    rows = client.search_releases(date(2026, 11, 13), date(2026, 11, 17))
    assert [r.published_at for r in rows] == [
        "2026-11-16T16:56:20+00:00",
        "2026-11-17T16:56:20+00:00",
    ]
    assert rows[0].url == "https://example/rel/16.xml"
    url, kwargs = session.calls[0]
    assert url == "https://example/searchReleases"
    assert kwargs["headers"]["SOAPAction"] == "searchReleases"
    xml = ET.fromstring(kwargs["data"])
    fields = {x.tag.split("}")[-1]: x.text for x in xml.iter() if not list(x)}
    assert fields["startPublicationDate"] == "13/11/2026"
    assert fields["endPublicationDate"] == "17/11/2026"
    assert fields["sortFlag"] == "ASC"
    assert fields["releaseType"] == "EligibleAssetsList"


@pytest.mark.parametrize(
    "payload",
    [
        b"<not-xml",
        search_response(error="Syntax not allowed!"),
        search_response(("16/11/2026", "https://other.example/steal")),
        search_response(("16/11/2026", "https://example/rel/16.xml"), count=2),
        search_response(("16/11/2026", "https://example/rel/16.xml")).replace(
            b"EligibleAssetsList", b"WrongType"
        ),
        b"<Envelope><Fault><faultstring>Unavailable</faultstring></Fault></Envelope>",
    ],
)
def test_search_rejects_invalid_or_incomplete_metadata(payload):
    client = ECBMIDClient(
        base_url="https://example",
        session=Session([(200, payload)]),
        rate_limit_per_minute=0,
    )
    with pytest.raises(ECBReleaseValidationError):
        client.search_releases(date(2026, 11, 13), date(2026, 11, 17))


def test_search_uses_bounded_date_windows_and_retries():
    empty = search_response()
    session = Session([(503, b""), (200, empty), (200, empty)])
    waits = []
    client = ECBMIDClient(
        base_url="https://example",
        session=session,
        rate_limit_per_minute=0,
        max_retries=1,
        sleep=waits.append,
    )
    assert client.search_releases(date(2026, 1, 1), date(2026, 2, 2)) == []
    assert len(waits) == 1
    assert len(session.calls) == 3

    def period(call):
        root = ET.fromstring(call[1]["data"])
        return root.find(".//startPublicationDate").text, root.find(
            ".//endPublicationDate"
        ).text

    assert period(session.calls[0]) == ("01/01/2026", "31/01/2026")
    assert period(session.calls[2]) == ("01/02/2026", "02/02/2026")
