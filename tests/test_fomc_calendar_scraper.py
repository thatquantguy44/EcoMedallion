"""FOMC calendar scraper: parsing, diffing, and YAML rendering.

Spec: ``docs/handoffs/fomc_calendar_scraper.md``.

These tests cover the parser, the differ, the YAML renderer, and the `requests`
fetch backend (intercepted with `responses`, so the suite stays hermetic — no
network). The Selenium backend is deliberately untested: driving a real browser
would make the suite slow, flaky, and driver-dependent, which the rest of this
repo's tests are not.

Two fixtures, deliberately:

``fomccalendars.html`` is a real capture of the live page (2026-09-15) and
carries the main assertions — so these tests now prove the parser matches
real markup, which until that capture they could not.

``fomccalendars_synthetic.html`` is the older hand-built page, kept only for
"(unscheduled)" rows, which have aged off the live calendar. See the banner
inside each file.

One-day meetings are a shape NEITHER fixture contains — every meeting on the
captured page is two-day, and the synthetic page has no one-day row either.
``test_label_shapes`` covers that shape with its own inline HTML.
"""

from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path

import pytest
import responses

from fred_pipeline.catalogs.fomc_calendar import (
    FOMC_CALENDAR_URL,
    FOMCMeeting,
    FOMCScrapeError,
    apply_calendar_refresh,
    diff_against_config,
    fetch_calendar_html,
    fetch_calendar_html_requests,
    format_yaml_block,
    overfull_years,
    parse_fomc_calendar,
    runway_days,
    runway_level,
)

FIXTURE = Path(__file__).parent / "fixtures" / "fomccalendars.html"
SYNTHETIC_FIXTURE = Path(__file__).parent / "fixtures" / "fomccalendars_synthetic.html"
REPO_FOMC_CONFIG = Path(__file__).parent.parent / "config" / "fomc.yml"


@pytest.fixture(scope="module")
def meetings() -> list[FOMCMeeting]:
    """Parsed from the real captured page."""
    return parse_fomc_calendar(FIXTURE.read_text(encoding="utf-8"), warn=False)


@pytest.fixture(scope="module")
def synthetic_meetings() -> list[FOMCMeeting]:
    """Parsed from the hand-built page, for shapes the live capture lacks."""
    return parse_fomc_calendar(
        SYNTHETIC_FIXTURE.read_text(encoding="utf-8"), warn=False
    )


# ---- parsing ----------------------------------------------------------------


def test_parses_every_scheduled_meeting(meetings):
    """The real page: seven complete years at the Fed's 8/year cadence, plus
    the single 2028 meeting that only the advance-notice sentence announces."""
    assert len(meetings) == 57
    per_year = {}
    for m in meetings:
        per_year[m.decision_date.year] = per_year.get(m.decision_date.year, 0) + 1
    assert per_year == {
        2021: 8,
        2022: 8,
        2023: 8,
        2024: 8,
        2025: 8,
        2026: 8,
        2027: 8,
        2028: 1,
    }


def test_decision_date_is_the_second_day_of_a_two_day_meeting(meetings):
    """The rule the whole tool exists to get right: the statement lands on
    day two, so day two is the date the model chains between."""
    january = next(m for m in meetings if m.decision_date == date(2027, 1, 27))
    assert january.start_date == date(2027, 1, 26)
    assert january.is_two_day


def test_month_boundary_meeting_decides_in_the_second_month(meetings):
    """'Apr/May 30-1' decides on 1 MAY. A naive parser reads the first month
    for both days and silently produces 1 April -- a month early.

    All three of these are real rows on the captured page.
    """
    apr_may = next(m for m in meetings if m.decision_date == date(2024, 5, 1))
    assert apr_may.start_date == date(2024, 4, 30)

    # Both of these also cross a YEAR-adjacent month boundary within the panel.
    jan_feb = next(m for m in meetings if m.decision_date == date(2023, 2, 1))
    assert jan_feb.start_date == date(2023, 1, 31)

    oct_nov = next(m for m in meetings if m.decision_date == date(2023, 11, 1))
    assert oct_nov.start_date == date(2023, 10, 31)


def test_projection_asterisk_is_captured(meetings):
    sep = next(m for m in meetings if m.decision_date == date(2027, 3, 17))
    assert sep.is_projection_meeting
    plain = next(m for m in meetings if m.decision_date == date(2027, 1, 27))
    assert not plain.is_projection_meeting
    # The Fed runs four SEP meetings a year across the seven complete years.
    assert sum(1 for m in meetings if m.is_projection_meeting) == 28


def test_advance_notice_meeting_is_parsed_with_its_stated_year(meetings):
    """The furthest-out meeting is announced in prose BELOW the last year
    panel -- 'A two-day meeting is scheduled for January 25-26, 2028.' -- and
    is the only place that date appears. Reading it with the enclosing panel's
    year instead of its own produced a phantom 2027-01-26 meeting.
    """
    assert date(2028, 1, 26) in {m.decision_date for m in meetings}
    assert date(2027, 1, 26) not in {m.decision_date for m in meetings}


def test_page_footer_is_not_mistaken_for_a_meeting(meetings):
    """The page ends with 'Last Update: August 19, 2026'. Matching a month and
    a number anywhere in a line turned that stamp into an August 2027 meeting
    -- a date the Fed has never scheduled, in a month it does not meet in.
    """
    assert date(2027, 8, 19) not in {m.decision_date for m in meetings}
    assert not [m for m in meetings if m.decision_date.month == 8]


def test_notation_vote_is_skipped(meetings):
    """A notation vote is not a rate decision."""
    labels = " ".join(m.raw_label.lower() for m in meetings)
    assert "notation" not in labels


def test_unscheduled_meetings_are_skipped(synthetic_meetings):
    """Emergency inter-meeting cuts are not scheduled decisions, and the
    probability engine models the scheduled path.

    Synthetic fixture: the 2020 emergency cuts have aged off the live page.
    """
    dates = {m.decision_date for m in synthetic_meetings}
    assert date(2020, 3, 3) not in dates
    assert date(2020, 3, 15) not in dates
    # ... while the scheduled meetings in that same panel survive
    assert date(2020, 1, 29) in dates
    assert date(2020, 4, 29) in dates


def test_publication_dates_are_not_mistaken_for_meetings(meetings):
    """'Minutes: PDF | HTML (Released February 18, 2026)' must not parse as a
    meeting on 18 February. Real markup -- the captured page is full of these.
    """
    dates = {m.decision_date for m in meetings}
    assert date(2026, 2, 18) not in dates
    assert date(2026, 4, 8) not in dates


def test_results_are_sorted_and_deduplicated(meetings):
    dates = [m.decision_date for m in meetings]
    assert dates == sorted(dates)
    assert len(dates) == len(set(dates))


@pytest.mark.parametrize(
    "label,year,expected",
    [
        ("January 27-28", 2026, date(2026, 1, 28)),
        ("March 3", 2026, date(2026, 3, 3)),  # one-day meeting
        ("November 4-5*", 2026, date(2026, 11, 5)),  # projections
        ("April/May 30-1", 2026, date(2026, 5, 1)),  # month boundary
        ("Dec/Jan 31-1", 2026, date(2027, 1, 1)),  # YEAR boundary
    ],
)
def test_label_shapes(label, year, expected):
    html = (
        f'<h4>{year} FOMC Meetings</h4><div class="panel-body">'
        f'<div class="row"><div>{label}</div></div></div>'
    )
    (meeting,) = parse_fomc_calendar(html, warn=False)
    assert meeting.decision_date == expected


def test_month_and_days_in_sibling_elements():
    """The live page splits them, which is why the parser is line-based rather
    than element-based."""
    html = (
        '<h4>2027 FOMC Meetings</h4><div class="panel-body">'
        '<div class="row fomc-meeting">'
        '<div class="fomc-meeting__month"><strong>September</strong></div>'
        '<div class="fomc-meeting__date">14-15*</div>'
        "</div></div>"
    )
    (meeting,) = parse_fomc_calendar(html, warn=False)
    assert meeting.decision_date == date(2027, 9, 15)
    assert meeting.is_projection_meeting


# ---- failure behaviour ------------------------------------------------------


@pytest.mark.parametrize(
    "html", ["", "   ", "<html><body><p>Nothing here</p></body></html>"]
)
def test_unparseable_page_raises_rather_than_returning_empty(html):
    """An empty list would read as 'no meetings scheduled' and silently shorten
    the modelled policy path. A structure change must be loud."""
    with pytest.raises(FOMCScrapeError):
        parse_fomc_calendar(html, warn=False)


def test_importing_the_module_does_not_import_selenium():
    """Selenium is an optional extra for this tool, not a pipeline dependency.

    Checked in a subprocess: selenium may well be installed in the developer's
    environment and already imported by something else in this one, so an
    in-process ``sys.modules`` check would prove nothing.
    """
    import subprocess
    import sys

    repo_root = Path(__file__).resolve().parents[1]
    probe = (
        "import sys; import fred_pipeline.catalogs.fomc_calendar; "
        "print('selenium' in sys.modules)"
    )
    result = subprocess.run(
        [sys.executable, "-c", probe],
        capture_output=True,
        text=True,
        cwd=repo_root,
        env={"PYTHONPATH": str(repo_root / "src"), "PATH": os.environ.get("PATH", "")},
        check=True,
    )
    assert result.stdout.strip() == "False", (
        "importing fomc_calendar pulled in selenium; the import must stay "
        "inside fetch_calendar_html so the module works without the extra"
    )


# ---- fetch backends ---------------------------------------------------------
# The requests backend IS tested -- `responses` intercepts HTTP, so these stay
# hermetic. The Selenium backend is not: driving a real browser would make the
# suite slow, flaky and driver-dependent.


@responses.activate
def test_requests_backend_returns_the_page_body():
    responses.add(responses.GET, FOMC_CALENDAR_URL, body="<html>ok</html>", status=200)
    assert fetch_calendar_html_requests(FOMC_CALENDAR_URL) == "<html>ok</html>"


@responses.activate
def test_requests_backend_identifies_itself_honestly():
    """The User-Agent says what the tool is rather than impersonating a
    browser, and points at the repo so an admin can see who is calling."""
    responses.add(responses.GET, FOMC_CALENDAR_URL, body="<html>ok</html>", status=200)
    fetch_calendar_html_requests(FOMC_CALENDAR_URL)
    sent = responses.calls[0].request.headers["User-Agent"]
    assert "fomc-calendar-scraper" in sent
    assert "Mozilla" not in sent


@responses.activate
@pytest.mark.parametrize("status", [403, 404, 500, 503])
def test_requests_backend_raises_on_http_error(status):
    responses.add(responses.GET, FOMC_CALENDAR_URL, body="nope", status=status)
    with pytest.raises(FOMCScrapeError, match="HTTP GET"):
        fetch_calendar_html_requests(FOMC_CALENDAR_URL)


@responses.activate
def test_requests_backend_raises_on_empty_body():
    responses.add(responses.GET, FOMC_CALENDAR_URL, body="   ", status=200)
    with pytest.raises(FOMCScrapeError, match="empty body"):
        fetch_calendar_html_requests(FOMC_CALENDAR_URL)


@responses.activate
def test_auto_backend_uses_requests_when_it_works():
    """Selenium must not be touched on the happy path -- if it were, the
    scraper would need a driver for a page that is plain static HTML."""
    responses.add(responses.GET, FOMC_CALENDAR_URL, body="<html>ok</html>", status=200)
    assert fetch_calendar_html(FOMC_CALENDAR_URL, backend="auto") == "<html>ok</html>"
    assert len(responses.calls) == 1


@responses.activate
def test_auto_backend_falls_back_to_selenium_and_reports_both_failures(monkeypatch):
    responses.add(responses.GET, FOMC_CALENDAR_URL, status=503)

    def _boom(*_args, **_kwargs):
        raise FOMCScrapeError("driver unavailable")

    monkeypatch.setattr(
        "fred_pipeline.catalogs.fomc_calendar.fetch_calendar_html_selenium", _boom
    )
    with pytest.raises(FOMCScrapeError) as excinfo:
        fetch_calendar_html(FOMC_CALENDAR_URL, backend="auto")

    message = str(excinfo.value)
    # Both causes must survive: the requests failure is usually the
    # informative one, and hiding it sends you debugging the wrong layer.
    assert "requests:" in message and "HTTP GET" in message
    assert "selenium:" in message and "driver unavailable" in message


@responses.activate
def test_explicit_requests_backend_never_falls_back(monkeypatch):
    responses.add(responses.GET, FOMC_CALENDAR_URL, status=500)
    monkeypatch.setattr(
        "fred_pipeline.catalogs.fomc_calendar.fetch_calendar_html_selenium",
        lambda *a, **k: pytest.fail("selenium must not be used for backend='requests'"),
    )
    with pytest.raises(FOMCScrapeError):
        fetch_calendar_html(FOMC_CALENDAR_URL, backend="requests")


def test_unknown_backend_is_rejected():
    with pytest.raises(FOMCScrapeError, match="unknown backend"):
        fetch_calendar_html(FOMC_CALENDAR_URL, backend="curl")


@responses.activate
def test_requests_backend_feeds_the_parser_end_to_end():
    """The two halves fit: fetch over HTTP, parse to meetings, no browser."""
    responses.add(
        responses.GET,
        FOMC_CALENDAR_URL,
        body=FIXTURE.read_text(encoding="utf-8"),
        status=200,
    )
    html = fetch_calendar_html(FOMC_CALENDAR_URL, backend="requests")
    assert len(parse_fomc_calendar(html, warn=False)) == 57


# ---- diffing ----------------------------------------------------------------


def _m(d: date) -> FOMCMeeting:
    return FOMCMeeting(decision_date=d, start_date=None, year=d.year)


def test_diff_reports_meetings_missing_from_config():
    today = date(2026, 8, 13)
    scraped = [_m(date(2026, 9, 16)), _m(date(2026, 12, 9)), _m(date(2027, 1, 27))]
    configured = [date(2026, 9, 16), date(2026, 12, 9)]
    diff = diff_against_config(scraped, configured, today=today)
    assert diff.missing_from_config == (date(2027, 1, 27),)
    assert diff.absent_upstream == ()
    assert not diff.in_sync


def test_diff_reports_configured_dates_the_fed_no_longer_lists():
    today = date(2026, 8, 13)
    diff = diff_against_config(
        [_m(date(2026, 9, 16))],
        [date(2026, 9, 16), date(2026, 11, 4)],
        today=today,
    )
    assert diff.absent_upstream == (date(2026, 11, 4),)


# ---- a lost advance notice must not look like a moved meeting ---------------


def test_diff_flags_a_lost_advance_notice_rather_than_a_moved_meeting():
    """The furthest meeting comes only from a prose sentence. If that stops
    parsing, the config's last date shows up as 'the Fed no longer lists this'
    -- which reads as a MOVED MEETING and points at entirely the wrong problem.
    """
    today = date(2027, 6, 1)
    # Panels parsed fine; the advance-notice sentence did not match.
    scraped = [_m(date(2027, 9, 15)), _m(date(2027, 12, 8))]
    configured = [date(2027, 9, 15), date(2027, 12, 8), date(2028, 1, 26)]

    diff = diff_against_config(scraped, configured, today=today)

    assert diff.absent_upstream == (date(2028, 1, 26),)
    assert diff.advance_notice_missing


def test_a_genuinely_moved_meeting_is_not_blamed_on_the_advance_notice():
    """The distinguishing signature is that the missing date is beyond
    everything parsed. A date that vanished from the MIDDLE of the calendar is
    a real calendar change, not a parsing failure.
    """
    today = date(2027, 6, 1)
    scraped = [_m(date(2027, 9, 15)), _m(date(2027, 12, 8))]
    configured = [date(2027, 9, 15), date(2027, 10, 27), date(2027, 12, 8)]

    diff = diff_against_config(scraped, configured, today=today)

    assert diff.absent_upstream == (date(2027, 10, 27),)
    assert not diff.advance_notice_missing


def test_a_present_advance_notice_clears_the_flag():
    today = date(2027, 6, 1)
    notice = FOMCMeeting(
        decision_date=date(2028, 1, 26),
        start_date=date(2028, 1, 25),
        year=2028,
        from_advance_notice=True,
    )
    diff = diff_against_config(
        [_m(date(2027, 12, 8)), notice],
        [date(2027, 12, 8), date(2028, 1, 26), date(2028, 3, 15)],
        today=today,
    )
    # Something else is absent upstream, but the notice DID parse, so this is
    # not the lost-sentence case.
    assert diff.absent_upstream == (date(2028, 3, 15),)
    assert not diff.advance_notice_missing


def test_the_real_page_marks_its_advance_notice_meeting(meetings):
    """On the captured page exactly one meeting comes from the notice."""
    from_notice = [m for m in meetings if m.from_advance_notice]
    assert [m.decision_date for m in from_notice] == [date(2028, 1, 26)]


# ---- too many meetings is as wrong as too few -------------------------------


def test_a_year_with_more_than_eight_meetings_raises():
    """The blind spot that let both 2026-09-15 bugs through: the only
    structural check fired on too FEW meetings, so two phantom dates sailed
    past it. A phantom is worse than a gap -- a gap shortens the modelled path
    and the runway alarm eventually catches it, while a phantom date the Fed
    never scheduled gets chained into the rate path unquestioned.
    """
    rows = "".join(
        f'<div class="row"><div>January {d}-{d + 1}</div></div>'
        for d in range(1, 20, 2)
    )
    html = f'<h4>2027 FOMC Meetings</h4><div class="panel-body">{rows}</div>'

    with pytest.raises(FOMCScrapeError, match="MORE than 8"):
        parse_fomc_calendar(html, warn=False)


def test_exactly_eight_meetings_is_fine():
    """8/year is the Fed's actual cadence -- the guard must not fire on it."""
    rows = "".join(
        f'<div class="row"><div>January {d}-{d + 1}</div></div>'
        for d in range(1, 16, 2)
    )
    html = f'<h4>2027 FOMC Meetings</h4><div class="panel-body">{rows}</div>'

    assert len(parse_fomc_calendar(html, warn=False)) == 8


@pytest.mark.parametrize(
    "per_year,expected",
    [
        ({2027: 8}, []),
        ({2027: 9}, [2027]),
        ({2026: 8, 2027: 12}, [2027]),
        ({2026: 1}, []),  # a preliminary year is short, not overfull
    ],
)
def test_overfull_years(per_year, expected):
    assert sorted(overfull_years(per_year)) == expected


# ---- runway / escalation ----------------------------------------------------


def test_runway_days_uses_the_last_meeting_and_an_injected_clock():
    dates = [date(2027, 1, 27), date(2027, 12, 8)]
    assert runway_days(dates, today=date(2027, 1, 1)) == 341
    assert runway_days([], today=date(2027, 1, 1)) is None


@pytest.mark.parametrize(
    "remaining,expected",
    [
        (400, "ok"),
        (271, "ok"),
        (270, "due"),  # boundaries are inclusive of the more severe level
        (121, "due"),
        (120, "priority"),
        (46, "priority"),
        (45, "urgent"),
        (1, "urgent"),
        (0, "expired"),
        (-30, "expired"),
    ],
)
def test_runway_level_at_every_boundary(remaining, expected):
    """Tested at the exact thresholds with an injected clock -- the wall-clock
    read is what made the old runway check a time bomb."""
    today = date(2027, 1, 1)
    last = today + timedelta(days=remaining)
    assert runway_level([last], today=today) == expected


def test_runway_level_of_an_empty_calendar_is_expired():
    assert runway_level([], today=date(2027, 1, 1)) == "expired"


def test_diff_ignores_past_meetings():
    """Past meetings drop off the forward calendar but stay in the config --
    comparing them would report drift on every single run."""
    today = date(2026, 8, 13)
    diff = diff_against_config(
        [_m(date(2026, 9, 16))],
        [date(2026, 1, 28), date(2026, 3, 18), date(2026, 9, 16)],
        today=today,
    )
    assert diff.in_sync


def test_diff_against_the_repo_config(meetings):
    """Sanity check that the two halves fit together: with an empty config,
    every future meeting on the page is reported missing. Shape only -- the
    CLI tests below check real contents against the real config."""
    diff = diff_against_config(meetings, [], today=date(2026, 8, 13))
    assert all(d >= date(2026, 8, 13) for d in diff.missing_from_config)


# ---- rendering --------------------------------------------------------------


def test_format_yaml_block_is_paste_ready():
    block = format_yaml_block(
        [
            FOMCMeeting(date(2027, 12, 8), None, 2027, is_projection_meeting=True),
            FOMCMeeting(date(2027, 1, 27), None, 2027),
        ]
    )
    assert block.splitlines() == [
        '  - "2027-01-27"',
        '  - "2027-12-08"  # SEP / projections',
    ]


def test_format_yaml_block_parses_back_as_yaml():
    import yaml

    block = format_yaml_block([FOMCMeeting(date(2028, 1, 26), None, 2028)])
    loaded = yaml.safe_load("meeting_dates:\n" + block)
    assert loaded["meeting_dates"] == ["2028-01-26"]


# ---- CLI: --check and --check --json ----------------------------------------
#
# These call the script's main() directly against the captured page. The
# script compares against today's date, so "today" is pinned to the capture
# date by wrapping its date-dependent helpers with a fixed `today`. Only the
# clock is fixed; the real diff and runway logic still runs. Without this,
# these tests would change meaning once 2028-01-26 passes.

CAPTURE_DATE = date(2026, 9, 15)
SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "scrape_fomc_calendar.py"
NOTICE_SENTENCE = "A two-day meeting is scheduled for January 25-26, 2028."


@pytest.fixture
def cli(monkeypatch):
    import functools
    import importlib.util

    from fred_pipeline.catalogs import fomc_calendar as fc

    spec = importlib.util.spec_from_file_location("scrape_fomc_calendar", SCRIPT)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(
        module,
        "diff_against_config",
        functools.partial(fc.diff_against_config, today=CAPTURE_DATE),
    )
    monkeypatch.setattr(
        module, "runway_days", functools.partial(fc.runway_days, today=CAPTURE_DATE)
    )
    monkeypatch.setattr(
        module, "runway_level", functools.partial(fc.runway_level, today=CAPTURE_DATE)
    )
    return module


def _config_with(tmp_path, dates):
    p = tmp_path / "fomc.yml"
    p.write_text("meeting_dates:\n" + "".join(f'  - "{d}"\n' for d in dates))
    return p


# The real config's future meetings as of the capture date.
_FUTURE = [
    "2026-09-16", "2026-10-28", "2026-12-09",
    "2027-01-27", "2027-03-17", "2027-04-28", "2027-06-09",
    "2027-07-28", "2027-09-15", "2027-10-27", "2027-12-08",
    "2028-01-26",
]  # fmt: skip


def _run_json(cli, capsys, html_file, config):
    import json

    code = cli.main(
        ["--html-file", str(html_file), "--config", str(config), "--check", "--json"]
    )
    return code, json.loads(capsys.readouterr().out)


def test_json_check_in_sync_against_the_real_page(cli, capsys, tmp_path):
    code, out = _run_json(cli, capsys, FIXTURE, _config_with(tmp_path, _FUTURE))

    assert code == 0
    assert out == {
        "schema_version": "1.0",
        "in_sync": True,
        "missing_from_config": [],
        "absent_upstream": [],
        "advance_notice_missing": False,
        "parsed_count": 57,
        "parsed_through": "2028-01-26",
        "configured_through": "2028-01-26",
        "runway_days": 498,
        "runway_level": "ok",
        "yaml_to_add": "",
    }


def test_json_check_reports_a_missing_meeting_with_paste_ready_yaml(
    cli, capsys, tmp_path
):
    config = _config_with(tmp_path, [d for d in _FUTURE if d != "2027-12-08"])
    code, out = _run_json(cli, capsys, FIXTURE, config)

    assert code == 1
    assert out["in_sync"] is False
    assert out["missing_from_config"] == ["2027-12-08"]
    assert out["absent_upstream"] == []
    assert out["advance_notice_missing"] is False
    assert out["yaml_to_add"] == '  - "2027-12-08"  # SEP / projections'


def test_json_check_flags_a_lost_advance_notice(cli, capsys, tmp_path):
    """The real page with only the advance-notice sentence removed: the Jan
    2028 meeting disappears from the parse, and the output must say the note
    was lost rather than leave it looking like a moved meeting."""
    html = FIXTURE.read_text(encoding="utf-8")
    assert html.count(NOTICE_SENTENCE) == 1
    page = tmp_path / "no_notice.html"
    page.write_text(html.replace(NOTICE_SENTENCE, ""), encoding="utf-8")

    code, out = _run_json(cli, capsys, page, _config_with(tmp_path, _FUTURE))

    assert code == 1
    assert out["absent_upstream"] == ["2028-01-26"]
    assert out["advance_notice_missing"] is True
    assert out["parsed_through"] == "2027-12-08"


def test_prose_check_blames_the_parser_for_a_lost_advance_notice(cli, capsys, tmp_path):
    html = FIXTURE.read_text(encoding="utf-8")
    page = tmp_path / "no_notice.html"
    page.write_text(html.replace(NOTICE_SENTENCE, ""), encoding="utf-8")

    code = cli.main(
        ["--html-file", str(page), "--config", str(_config_with(tmp_path, _FUTURE)),
         "--check"]
    )  # fmt: skip
    out = capsys.readouterr().out

    assert code == 1
    assert "PARSER problem" in out
    assert "a meeting may have moved" not in out


def test_prose_check_still_calls_a_mid_calendar_gap_a_moved_meeting(
    cli, capsys, tmp_path
):
    config = _config_with(tmp_path, _FUTURE + ["2027-11-10"])
    code = cli.main(["--html-file", str(FIXTURE), "--config", str(config), "--check"])
    out = capsys.readouterr().out

    assert code == 1
    assert "a meeting may have moved" in out
    assert "PARSER problem" not in out


# ---- config editing (spec008 §5 Decision 2 / §8 Phase 2) --------------------
#
# apply_calendar_refresh is pure string-in/string-out, so these run against
# both a small synthetic fixture (precise, easy-to-read expected output) and
# the real committed config/fomc.yml (the golden test spec008 §8 Phase 2
# explicitly asks for: "a config edited by the tool differs from a hand-edit
# only in the dates added").

_SYNTHETIC_CONFIG = """\
# header comment
calendar_provenance:
  source_url: https://example.gov/calendar
  last_verified: 2026-01-01
  verified_by: manual
  # the Fed's own horizon
  published_through: 2026-06-10

meeting_dates:
  - "2026-01-15"
  - "2026-03-18"
  # a comment explaining the last one
  - "2026-06-10"

bucket_step_bps: 25
"""


def test_apply_calendar_refresh_inserts_into_the_middle():
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026)],
        last_verified=date(2026, 2, 2),
    )
    lines = updated.splitlines()
    idx = lines.index('  - "2026-03-18"')
    assert lines[idx - 1] == '  - "2026-02-01"'


def test_apply_calendar_refresh_appends_at_the_end():
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [FOMCMeeting(date(2026, 8, 12), date(2026, 8, 11), 2026)],
        last_verified=date(2026, 2, 2),
    )
    lines = updated.splitlines()
    md_idx = lines.index("meeting_dates:")
    item_lines = [
        line for line in lines[md_idx + 1 :] if line.strip().startswith('- "')
    ]
    assert item_lines[-1] == '  - "2026-08-12"'


def test_apply_calendar_refresh_is_a_true_noop_when_already_present():
    already_there = FOMCMeeting(date(2026, 3, 18), date(2026, 3, 17), 2026)
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG, [already_there], last_verified=date(2026, 2, 2)
    )
    assert updated == _SYNTHETIC_CONFIG  # byte-identical: no bump either


def test_apply_calendar_refresh_skips_present_dates_but_keeps_new_ones():
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [
            FOMCMeeting(date(2026, 3, 18), date(2026, 3, 17), 2026),  # already there
            FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026),  # new
        ],
        last_verified=date(2026, 2, 2),
    )
    item_lines = [
        line.split("#")[0].strip()
        for line in updated.splitlines()
        if line.strip().startswith('- "')
    ]
    assert item_lines == [
        '- "2026-01-15"',
        '- "2026-02-01"',
        '- "2026-03-18"',
        '- "2026-06-10"',
    ]


def test_apply_calendar_refresh_preserves_the_leading_comment_on_reorder():
    """The comment above 2026-06-10 must stay attached to it, not get
    stranded above whatever now sorts immediately before it."""
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [FOMCMeeting(date(2026, 5, 1), date(2026, 4, 30), 2026)],
        last_verified=date(2026, 2, 2),
    )
    lines = updated.splitlines()
    idx = lines.index("  # a comment explaining the last one")
    assert lines[idx + 1] == '  - "2026-06-10"'
    assert lines[idx - 1] == '  - "2026-05-01"'


def test_apply_calendar_refresh_renders_projection_suffix():
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [
            FOMCMeeting(
                date(2026, 2, 1), date(2026, 1, 31), 2026, is_projection_meeting=True
            )
        ],
        last_verified=date(2026, 2, 2),
    )
    assert '  - "2026-02-01"  # SEP / projections' in updated.splitlines()


def test_apply_calendar_refresh_sorts_unsorted_input():
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [
            FOMCMeeting(date(2026, 5, 1), date(2026, 4, 30), 2026),
            FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026),
        ],
        last_verified=date(2026, 2, 2),
    )
    item_lines = [
        line.split("#")[0].strip()
        for line in updated.splitlines()
        if line.strip().startswith('- "')
    ]
    assert item_lines == [
        '- "2026-01-15"', '- "2026-02-01"', '- "2026-03-18"',
        '- "2026-05-01"', '- "2026-06-10"',
    ]  # fmt: skip


def test_apply_calendar_refresh_bumps_last_verified_and_verified_by():
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026)],
        verified_by="scraper",
        last_verified=date(2026, 2, 2),
    )
    assert "  last_verified: 2026-02-02" in updated.splitlines()
    assert "  verified_by: scraper" in updated.splitlines()
    # untouched: the field, its own comment, and everything else in the block
    assert "  source_url: https://example.gov/calendar" in updated.splitlines()
    assert "  # the Fed's own horizon" in updated.splitlines()
    assert "  published_through: 2026-06-10" in updated.splitlines()


def test_apply_calendar_refresh_bumps_published_through_when_given():
    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026)],
        last_verified=date(2026, 2, 2),
        published_through=date(2026, 9, 1),
    )
    assert "  published_through: 2026-09-01" in updated.splitlines()


def test_apply_calendar_refresh_defaults_last_verified_to_today(monkeypatch):
    import fred_pipeline.catalogs.fomc_calendar as fc

    class _FixedDate(date):
        @classmethod
        def today(cls):
            return date(2030, 1, 1)

    monkeypatch.setattr(fc, "date", _FixedDate)
    updated = fc.apply_calendar_refresh(
        _SYNTHETIC_CONFIG, [FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026)]
    )
    assert "  last_verified: 2030-01-01" in updated.splitlines()


def test_apply_calendar_refresh_tolerates_missing_provenance_block():
    """A pre-spec008 config with no calendar_provenance block must keep
    working (AC-009) -- the editor just skips the bump, it doesn't crash."""
    config = 'meeting_dates:\n  - "2026-01-15"\n\nbucket_step_bps: 25\n'
    updated = apply_calendar_refresh(
        config, [FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026)]
    )
    assert '  - "2026-02-01"' in updated.splitlines()
    assert "calendar_provenance" not in updated


def test_apply_calendar_refresh_rejects_config_with_no_meeting_dates_key():
    with pytest.raises(FOMCScrapeError):
        apply_calendar_refresh("bucket_step_bps: 25\n", [])


def test_apply_calendar_refresh_preserves_trailing_newline_state():
    no_trailing = _SYNTHETIC_CONFIG.rstrip("\n")
    updated = apply_calendar_refresh(
        no_trailing,
        [FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026)],
        last_verified=date(2026, 2, 2),
    )
    assert not updated.endswith("\n")

    with_trailing = _SYNTHETIC_CONFIG
    updated2 = apply_calendar_refresh(
        with_trailing,
        [FOMCMeeting(date(2026, 2, 1), date(2026, 1, 31), 2026)],
        last_verified=date(2026, 2, 2),
    )
    assert updated2.endswith("\n")


def test_apply_calendar_refresh_output_still_parses_as_yaml():
    import yaml

    updated = apply_calendar_refresh(
        _SYNTHETIC_CONFIG,
        [
            FOMCMeeting(
                date(2026, 2, 1), date(2026, 1, 31), 2026, is_projection_meeting=True
            )
        ],
        last_verified=date(2026, 2, 2),
    )
    parsed = yaml.safe_load(updated)
    assert parsed["meeting_dates"] == [
        "2026-01-15", "2026-02-01", "2026-03-18", "2026-06-10",
    ]  # fmt: skip
    assert parsed["calendar_provenance"]["last_verified"] == date(2026, 2, 2)


# ---- golden test against the real committed config --------------------------
#
# spec008 §8 Phase 2 exit gate, verbatim: "a config edited by the tool differs
# from a hand-edit only in the dates added." This diffs the tool's output
# against the actual config/fomc.yml on disk and asserts the only lines that
# differ are the inserted meeting, verification date and scraper provenance;
# comments and other fields survive untouched.


def test_apply_calendar_refresh_golden_against_the_real_config():
    original = REPO_FOMC_CONFIG.read_text(encoding="utf-8")
    orig_lines = original.splitlines()
    old_last_verified_line = next(
        line for line in orig_lines if line.strip().startswith("last_verified:")
    )

    new_meeting = FOMCMeeting(date(2028, 3, 14), date(2028, 3, 13), 2028)
    updated = apply_calendar_refresh(
        original, [new_meeting], last_verified=date(2026, 9, 22)
    )
    new_lines = updated.splitlines()

    added = [line for line in new_lines if line not in orig_lines]
    removed = [line for line in orig_lines if line not in new_lines]

    old_verified_by = next(
        line for line in orig_lines if line.strip().startswith("verified_by:")
    )
    expected_added = ['  - "2028-03-14"', "  last_verified: 2026-09-22"]
    expected_removed = [old_last_verified_line]
    if old_verified_by.strip() != "verified_by: scraper":
        expected_added.append("  verified_by: scraper")
        expected_removed.append(old_verified_by)
    assert sorted(added) == sorted(expected_added)
    assert sorted(removed) == sorted(expected_removed)

    # and it still has to actually load
    import yaml

    parsed = yaml.safe_load(updated)
    assert "2028-03-14" in parsed["meeting_dates"]
    assert parsed["meeting_dates"] == sorted(parsed["meeting_dates"])


def test_strategy_only_meeting_is_not_a_rate_decision():
    html = """<h3>2027 FOMC Meetings</h3>
    <div>September</div><div>14-15</div>
    <div>October</div><div>26-27</div><div>Monetary Policy Strategy Meeting</div>
    <div>November</div><div>16-17</div>"""
    dates = {
        meeting.decision_date.isoformat()
        for meeting in parse_fomc_calendar(html, warn=False)
    }
    assert dates == {"2027-09-15", "2027-11-17"}


@pytest.mark.parametrize(
    "prefix",
    [
        "",
        "<div>October</div><div>26-27</div><div>Unrelated text</div>",
        "<div>November</div><div>16-17</div><h3>2028 FOMC Meetings</h3>",
    ],
    ids=["orphan", "separated", "new-year"],
)
def test_unattached_strategy_label_refuses_to_guess(prefix):
    html = (
        "<h3>2027 FOMC Meetings</h3>"
        + prefix
        + "<div>Monetary Policy Strategy Meeting</div>"
    )
    with pytest.raises(FOMCScrapeError, match="strategy-only label"):
        parse_fomc_calendar(html, warn=False)


def test_revised_2027_calendar_has_seven_decisions_and_the_2028_notice():
    # Federal Reserve revised schedule, November 12, 2026:
    # https://www.federalreserve.gov/newsevents/pressreleases/monetary20261112a.htm
    html = """<h3>2027 FOMC Meetings</h3>
    <div>January</div><div>26-27</div>
    <div>March</div><div>16-17</div>
    <div>April</div><div>27-28</div>
    <div>June</div><div>8-9</div>
    <div>July</div><div>27-28</div>
    <div>September</div><div>14-15</div>
    <div>October</div><div>26-27</div><div>Monetary Policy Strategy Meeting</div>
    <div>November</div><div>16-17</div>
    <p>Note: A two-day meeting is scheduled for January 25-26, 2028.</p>"""
    meetings = parse_fomc_calendar(html, warn=False)
    assert [m.decision_date.isoformat() for m in meetings] == [
        "2027-01-27",
        "2027-03-17",
        "2027-04-28",
        "2027-06-09",
        "2027-07-28",
        "2027-09-15",
        "2027-11-17",
        "2028-01-26",
    ]
    assert meetings[-1].from_advance_notice
