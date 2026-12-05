"""The economic feed keeps provider and transport secrets out of run audits."""

import traceback

import pytest

from fred_pipeline.economic_feed_client import EconomicFeedFredClient
from fred_pipeline.sources.fred import FredAPIError

SYNTHETIC_KEY = "synthetic-credential-marker"
SYNTHETIC_URL = f"https://fake.invalid/observations?api_key={SYNTHETIC_KEY}"


def _client(session):
    return EconomicFeedFredClient(
        SYNTHETIC_KEY,
        session=session,
        max_retries=0,
        rate_limit_per_minute=0,
        sleep=lambda _seconds: None,
    )


def _check_safe_failure(error, message, status=None):
    assert str(error) == message
    assert error.status_code == status
    formatted = "".join(traceback.format_exception(error))
    assert SYNTHETIC_KEY not in formatted
    assert SYNTHETIC_URL not in formatted


def test_transport_exception_does_not_expose_request_url():
    class FailingSession:
        def get(self, *args, **kwargs):
            raise ConnectionError(f"Could not connect to {SYNTHETIC_URL}")

    with pytest.raises(FredAPIError) as failure:
        _client(FailingSession()).get_observations("SOFR")
    _check_safe_failure(
        failure.value, "FRED observation retrieval failed (FredAPIError)"
    )


def test_provider_error_preserves_only_http_status(fake_session_cls, fake_response_cls):
    session = fake_session_cls(
        [
            fake_response_cls(
                {"error_message": f"Rejected {SYNTHETIC_URL}"}, status_code=403
            )
        ]
    )
    with pytest.raises(FredAPIError) as failure:
        _client(session).get_observations_all_vintages("SOFR")
    _check_safe_failure(
        failure.value, "FRED observation retrieval failed (HTTP 403)", 403
    )


def test_malformed_payload_does_not_expose_its_content(
    fake_session_cls, fake_response_cls
):
    session = fake_session_cls(
        [fake_response_cls({"count": f"reflected from {SYNTHETIC_URL}"})]
    )
    with pytest.raises(FredAPIError) as failure:
        _client(session).get_observations("SOFR")
    _check_safe_failure(failure.value, "FRED observation retrieval failed (ValueError)")


def test_normalization_failure_does_not_expose_payload_fields():
    with pytest.raises(FredAPIError) as failure:
        _client(object()).normalize("SOFR", {SYNTHETIC_URL: SYNTHETIC_KEY})
    _check_safe_failure(
        failure.value, "FRED observation normalization failed (ValueError)"
    )


def test_vintage_cap_recovery_preserves_successful_payload(
    fake_session_cls, fake_response_cls
):
    payload = {
        "count": 1,
        "observations": [
            {
                "date": "2026-12-03",
                "value": "4.0",
                "realtime_start": "2026-12-04",
                "realtime_end": "9999-12-31",
            }
        ],
    }
    session = fake_session_cls(
        [
            fake_response_cls(
                {"error_message": "Exceeded maximum number of vintage dates."},
                status_code=400,
            ),
            fake_response_cls({"vintage_dates": ["2026-12-04"]}),
            fake_response_cls(payload),
        ]
    )
    client = _client(session)
    assert client.get_observations_all_vintages("SOFR") == payload
    assert len(session.calls) == 3
    assert session.calls[-1]["params"]["realtime_start"] == "2026-12-04"
    assert client.normalize("SOFR", payload)[0]["value"] == 4.0
