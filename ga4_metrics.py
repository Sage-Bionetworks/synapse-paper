"""Pull active users across Sage-owned domains from GA4 for a year or date interval.

Produces the figures used in the Synapse paper, e.g. "web traffic logs from 2024
indicate N active users": GA4's activeUsers metric (a user with an engaged
interaction) counted once across all Sage-owned domains for a calendar year or
an arbitrary inclusive date interval (e.g. the pre/post EO14117 block windows).
"""

import argparse
import datetime
import json
import re

from google.analytics.data_v1beta import BetaAnalyticsDataClient
from google.analytics.data_v1beta.types import (
    DateRange,
    Dimension,
    Filter,
    FilterExpression,
    FilterExpressionList,
    Metric,
    RunReportRequest,
)
from google.oauth2 import service_account


# GA4 Property ID from https://analytics.google.com/analytics/web/#/a29804340p311611973
PROPERTY_ID = "311611973"


# Sage-owned apex domains (suffix match). Anything not matching is dropped as
# spoofed/scraped GA4 hits. Add new apexes here when Sage stands up new portals.
# The portals should all be `synapse.org` subdomains and ad knoledge portal
# had a help docs site https://help.adknowledgeportal.org/apd/ which we
# won't count.
ALLOW_HOST_PATTERN = re.compile(
    "|".join([
        r"(^|\.)synapse\.org$",
        # r"(^|\.)sagebionetworks\.org$",
        # # r"(^|\.)sageit\.org$",
        # r"(^|\.)adknowledgeportal\.org$",
        # r"(^|\.)ampadportal\.org$",
        # r"(^|\.)nfdataportal\.org$",
        # r"(^|\.)eliteportal\.org$",
    ])
)

# Pre-prod subdomains that DO match an allowed apex (e.g. staging.synapse.org)
# but shouldn't pollute production analytics.
PREPROD_HOST_PATTERN = re.compile(
    r"^(staging|tst|dev|staging-signin|cdn-www|dev-signin|portal-dev\.dev)\."
)


def get_client(credentials_path: str) -> BetaAnalyticsDataClient:
    creds = service_account.Credentials.from_service_account_file(
        credentials_path,
        scopes=["https://www.googleapis.com/auth/analytics.readonly"],
    )
    return BetaAnalyticsDataClient(credentials=creds)


def year_bounds(year: int) -> tuple[str, str]:
    """Inclusive (start_date, end_date) ISO strings covering a calendar year."""
    return f"{year:04d}-01-01", f"{year:04d}-12-31"


def _validate_interval(start_date: str, end_date: str) -> int:
    """Check ISO YYYY-MM-DD dates with start <= end; return the inclusive day count."""
    start = datetime.date.fromisoformat(start_date)
    end = datetime.date.fromisoformat(end_date)
    if start > end:
        raise ValueError(f"start_date {start_date} is after end_date {end_date}")
    return (end - start).days + 1


def _allowed_host_filter() -> FilterExpression:
    """GA4 dimension filter: hostName is in the allowlist and not a pre-prod variant."""
    return FilterExpression(
        and_group=FilterExpressionList(
            expressions=[
                FilterExpression(filter=Filter(
                    field_name="hostName",
                    string_filter=Filter.StringFilter(
                        match_type=Filter.StringFilter.MatchType.PARTIAL_REGEXP,
                        value=ALLOW_HOST_PATTERN.pattern,
                    ),
                )),
                FilterExpression(not_expression=FilterExpression(filter=Filter(
                    field_name="hostName",
                    string_filter=Filter.StringFilter(
                        match_type=Filter.StringFilter.MatchType.PARTIAL_REGEXP,
                        value=PREPROD_HOST_PATTERN.pattern,
                    ),
                ))),
            ]
        )
    )


def get_active_users(
    credentials_path: str,
    start_date: str,
    end_date: str,
    property_id: str = PROPERTY_ID,
) -> dict:
    """Deduplicated active users across all Sage-owned domains for a date interval.

    GA4's activeUsers metric (a user with an engaged interaction) counted once
    across all allowed domains, not the sum of per-domain rows: a user who hit
    both synapse.org and accounts.synapse.org is counted once. Spoofed/scraped
    hostnames and pre-prod variants are excluded via the allowlist.

    A user is also counted once across the whole interval, so the counts for
    two adjacent intervals sum to *at least* the count for their union.

    Args:
        credentials_path: Path to GA4 service account JSON file.
        start_date: Inclusive start date, ISO YYYY-MM-DD (property timezone).
        end_date: Inclusive end date, ISO YYYY-MM-DD (property timezone).
        property_id: GA4 numeric property ID.

    Returns:
        Dict with the date range queried, its length in days, and the
        active_users count.
    """
    n_days = _validate_interval(start_date, end_date)
    client = get_client(credentials_path)
    request = RunReportRequest(
        property=f"properties/{property_id}",
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        metrics=[Metric(name="activeUsers")],
        dimension_filter=_allowed_host_filter(),
    )
    response = client.run_report(request)
    active = int(response.rows[0].metric_values[0].value) if response.rows else 0
    return {
        "property_id": property_id,
        "start_date": start_date,
        "end_date": end_date,
        "n_days": n_days,
        "active_users": active,
    }


def get_monthly_active_users(
    credentials_path: str,
    start_date: str,
    end_date: str,
    property_id: str = PROPERTY_ID,
) -> dict:
    """Monthly active users across Sage-owned domains for each month of an interval.

    Same allowlist and activeUsers metric as get_active_users, but broken down
    by GA4's `yearMonth` dimension so each row is deduplicated *within* that
    month. A user active in several months is counted once per month, so the sum
    of the monthly rows exceeds the deduplicated interval count and is not
    reported. If the interval starts or ends mid-month, the first/last rows
    cover only the days inside the interval.

    Args:
        credentials_path: Path to GA4 service account JSON file.
        start_date: Inclusive start date, ISO YYYY-MM-DD (property timezone).
        end_date: Inclusive end date, ISO YYYY-MM-DD (property timezone).
        property_id: GA4 numeric property ID.

    Returns:
        Dict with the date range, its length in days, and a `months` list of
        {month, active_users} sorted chronologically. Months with no traffic are
        omitted by GA4 rather than reported as zero.
    """
    n_days = _validate_interval(start_date, end_date)
    client = get_client(credentials_path)
    request = RunReportRequest(
        property=f"properties/{property_id}",
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        dimensions=[Dimension(name="yearMonth")],
        metrics=[Metric(name="activeUsers")],
        dimension_filter=_allowed_host_filter(),
    )
    response = client.run_report(request)

    # yearMonth comes back as YYYYMM; reformat to YYYY-MM for readability.
    months = sorted(
        (
            {
                "month": f"{row.dimension_values[0].value[:4]}-"
                         f"{row.dimension_values[0].value[4:]}",
                "active_users": int(row.metric_values[0].value),
            }
            for row in response.rows
        ),
        key=lambda r: r["month"],
    )

    return {
        "property_id": property_id,
        "start_date": start_date,
        "end_date": end_date,
        "n_days": n_days,
        "months": months,
    }


def _months_in_interval(start_date: str, end_date: str) -> list[str]:
    """YYYY-MM for every calendar month overlapping the inclusive interval."""
    start = datetime.date.fromisoformat(start_date)
    end = datetime.date.fromisoformat(end_date)
    months = []
    y, m = start.year, start.month
    while (y, m) <= (end.year, end.month):
        months.append(f"{y:04d}-{m:02d}")
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return months


def get_monthly_country_active_users(
    credentials_path: str,
    start_date: str,
    end_date: str,
    countries: list[str] | None = None,
    property_id: str = PROPERTY_ID,
) -> dict:
    """Monthly active users per country across Sage-owned domains for an interval.

    Same allowlist and activeUsers metric as get_active_users, broken down by
    GA4's `yearMonth` and `country` dimensions, so each row is deduplicated
    within one (month, country) cell. As in get_monthly_active_users, the
    first/last months cover only the days inside the interval.

    GA4 omits (month, country) cells with no traffic; they are filled with 0 so
    every reported country has a row for every month of the interval.

    Args:
        credentials_path: Path to GA4 service account JSON file.
        start_date: Inclusive start date, ISO YYYY-MM-DD (property timezone).
        end_date: Inclusive end date, ISO YYYY-MM-DD (property timezone).
        countries: GA4 country names to keep (e.g. ["China", "Hong Kong"]);
            None keeps every country. GA4 reports Hong Kong, Macao and Taiwan
            separately from China.
        property_id: GA4 numeric property ID.

    Returns:
        Dict with the date range, its length in days, the `months` covered, and
        a `rows` list of {month, country, active_users} sorted by month, then
        country.
    """
    n_days = _validate_interval(start_date, end_date)
    dimension_filter = _allowed_host_filter()
    if countries:
        dimension_filter = FilterExpression(
            and_group=FilterExpressionList(
                expressions=[
                    dimension_filter,
                    FilterExpression(filter=Filter(
                        field_name="country",
                        in_list_filter=Filter.InListFilter(values=list(countries)),
                    )),
                ]
            )
        )
    client = get_client(credentials_path)
    request = RunReportRequest(
        property=f"properties/{property_id}",
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        dimensions=[Dimension(name="yearMonth"), Dimension(name="country")],
        metrics=[Metric(name="activeUsers")],
        dimension_filter=dimension_filter,
        limit=250000,  # API max; default 10,000 would truncate long all-country pulls
    )
    response = client.run_report(request)

    months = _months_in_interval(start_date, end_date)
    counts = {}
    for row in response.rows:
        ym, country = (v.value for v in row.dimension_values)
        counts[(f"{ym[:4]}-{ym[4:]}", country)] = int(row.metric_values[0].value)
    reported = sorted(set(countries) if countries else {c for _, c in counts})
    rows = [
        {"month": month, "country": country,
         "active_users": counts.get((month, country), 0)}
        for month in months
        for country in reported
    ]

    return {
        "property_id": property_id,
        "start_date": start_date,
        "end_date": end_date,
        "n_days": n_days,
        "months": months,
        "rows": rows,
    }


def get_country_distribution(
    credentials_path: str,
    start_date: str,
    end_date: str,
    property_id: str = PROPERTY_ID,
) -> dict:
    """Active users by country across Sage-owned domains for a date interval.

    Produces the geographic-distribution figures, e.g. "geographic analysis of
    user locations in 2025 (n=N) shows usage is centered in the United States
    (88.48%)". activeUsers is broken down by GA4's `country` dimension under the
    same allowlist as get_active_users, then each country's share is its
    activeUsers over the summed total (n). Because a user active from more than
    one country is counted in each, n is the sum of per-country rows and may
    slightly exceed the deduplicated active-user count for the interval.

    GA4 reports Hong Kong, Macao and Taiwan as countries separate from China.

    Args:
        credentials_path: Path to GA4 service account JSON file.
        start_date: Inclusive start date, ISO YYYY-MM-DD (property timezone).
        end_date: Inclusive end date, ISO YYYY-MM-DD (property timezone).
        property_id: GA4 numeric property ID.

    Returns:
        Dict with the date range, its length in days, total n, the number of
        distinct countries (`n_countries`, excluding GA4's "(not set)" bucket
        for hits it couldn't geolocate), and a `countries` list of {country,
        active_users, pct} sorted by active_users descending.
    """
    n_days = _validate_interval(start_date, end_date)
    client = get_client(credentials_path)
    request = RunReportRequest(
        property=f"properties/{property_id}",
        date_ranges=[DateRange(start_date=start_date, end_date=end_date)],
        dimensions=[Dimension(name="country")],
        metrics=[Metric(name="activeUsers")],
        dimension_filter=_allowed_host_filter(),
    )
    response = client.run_report(request)

    countries = sorted(
        (
            {
                "country": row.dimension_values[0].value,
                "active_users": int(row.metric_values[0].value),
            }
            for row in response.rows
        ),
        key=lambda r: r["active_users"],
        reverse=True,
    )
    total = sum(c["active_users"] for c in countries)
    for c in countries:
        c["pct"] = round(100 * c["active_users"] / total, 2) if total else 0.0

    # GA4 emits "(not set)" for hits it can't geolocate; it isn't a country.
    n_countries = sum(1 for c in countries if c["country"] != "(not set)")

    return {
        "property_id": property_id,
        "start_date": start_date,
        "end_date": end_date,
        "n_days": n_days,
        "n": total,
        "n_countries": n_countries,
        "countries": countries,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description=(
            "Pull deduplicated active users across Sage domains from GA4 for a "
            "calendar year (--year) or an inclusive date interval "
            "(--start-date/--end-date)"
        )
    )
    parser.add_argument("credentials", help="Path to service account JSON file")
    parser.add_argument(
        "--year",
        type=int,
        help="Calendar year to report (e.g. --year 2024); shorthand for "
             "--start-date YYYY-01-01 --end-date YYYY-12-31",
    )
    parser.add_argument(
        "--start-date",
        help="Inclusive interval start, YYYY-MM-DD (use with --end-date)",
    )
    parser.add_argument(
        "--end-date",
        help="Inclusive interval end, YYYY-MM-DD (use with --start-date)",
    )
    parser.add_argument(
        "--countries",
        action="store_true",
        help="Report active users broken down by country (geographic distribution)",
    )
    parser.add_argument(
        "--monthly",
        action="store_true",
        help="Report active users broken down by month (monthly active users); "
             "combine with --countries for a month x country breakdown",
    )
    parser.add_argument(
        "--country",
        action="append",
        help="With --countries --monthly, keep only this GA4 country name "
             "(repeatable, e.g. --country China --country 'Hong Kong')",
    )
    parser.add_argument("--property-id", default=PROPERTY_ID)
    args = parser.parse_args()
    if args.country and not (args.countries and args.monthly):
        parser.error("--country requires --countries --monthly")

    has_interval = args.start_date is not None or args.end_date is not None
    if args.year is not None and has_interval:
        parser.error("use either --year or --start-date/--end-date, not both")
    if args.year is not None:
        start_date, end_date = year_bounds(args.year)
    elif args.start_date and args.end_date:
        start_date, end_date = args.start_date, args.end_date
    else:
        parser.error("provide --year, or both --start-date and --end-date")
    try:
        _validate_interval(start_date, end_date)
    except ValueError as e:
        parser.error(str(e))

    if args.countries and args.monthly:
        result = get_monthly_country_active_users(
            args.credentials, start_date, end_date, args.country, args.property_id
        )
    elif args.countries:
        result = get_country_distribution(
            args.credentials, start_date, end_date, args.property_id
        )
    elif args.monthly:
        result = get_monthly_active_users(
            args.credentials, start_date, end_date, args.property_id
        )
    else:
        result = get_active_users(
            args.credentials, start_date, end_date, args.property_id
        )

    print(json.dumps(result, indent=2))
