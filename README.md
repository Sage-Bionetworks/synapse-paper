# synapse-paper
This repository contains the code executed for the Synapse.org paper

## `synapse_usage.sql`

The Snowflake queries behind the paper's platform, storage, governance, metadata and challenge numbers. Each query is labelled with the paper section it feeds, e.g. `[3.2]` or `[4.2, Table 4]`. To run them you must be a Sage Bionetworks employee with access to our internal Snowflake data warehouse.

Run the `SET` statements at the top of the file first: every query uses these session variables.

| Variable | Value | Used by |
|---|---|---|
| `DATE_ANCHOR` | 2025-08-07 | Sections 2, 3.1, 3.2 and 5 |
| `YEAR_ANCHOR` | year of `DATE_ANCHOR` | whole-year numbers in Section 2 |
| `PORTAL_DATE_ANCHOR` | 2026-06-01 | Section 4.2 and Table 4 |
| `CHALLENGE_DATE_ANCHOR` | 2026-12-01 | the `rds_landing` snapshot read by Section 5 |

`DATE_ANCHOR` and `PORTAL_DATE_ANCHOR` are exclusive: queries count data from *before* that date, so the anchor day itself is not included. Section 4.3 uses fixed date ranges written into its queries.

Most queries read the `synapse`, `synapse_event` and `synapse_aggregate` schemas of `synapse_data_warehouse`. The user-count, open-data, governance and challenge queries also need access to `synapse_data_warehouse.synapse_raw`, `rds_raw`, `rds_landing` and `sage.governance`.

## `4.1-citations.py`

Produces every citation number in section 4.1. It combines DataCite citations of Synapse DOIs, the Make Data Count / Digital Science open data citations release (`MDC_RELEASE`), and the Europe PMC bare-synID table (`syn66047076`). Counts are restricted to DOIs minted on or before `DATE_ANCHOR` (2025-08-07, the same date as `synapse_usage.sql`, although the SQL excludes the anchor day itself) whose Synapse object is still live and public.

```
pip install requests synapseclient google-cloud-bigquery pydata-google-auth
python 4.1-citations.py                     # release in MDC_RELEASE
python 4.1-citations.py --release 202610    # another release
```

Releases posted on makedatacount.org download directly. Other releases are read from the public BigQuery table, which is free but opens a Google sign-in the first time. The Europe PMC step needs a Synapse login (`~/.synapseConfig`), or pass `--skip-europepmc`. Results go to `citations_output/` (a printed summary, `summary_<release>.json` and CSVs). An MDC release never changes, so its counts reproduce exactly; DataCite citation counts, Synapse object status and the Europe PMC table are read live, so those drift between runs.

## `ga4_metrics.py`

Pulls the paper's web traffic numbers from Google Analytics 4: active users (GA4's `activeUsers` metric) across Sage's `synapse.org` domains, counted once per user. Hits from other hostnames, which are spoofed or scraped traffic, and from pre-production subdomains such as `staging.synapse.org` are dropped. It needs a GA4 service account JSON key with read access to the Synapse property.

```
pip install google-analytics-data google-auth
python ga4_metrics.py creds.json --year 2024                                       # active users in 2024
python ga4_metrics.py creds.json --start-date 2025-01-01 --end-date 2025-06-30     # any inclusive date range
python ga4_metrics.py creds.json --year 2025 --countries                           # by country
python ga4_metrics.py creds.json --year 2025 --monthly                             # by month
python ga4_metrics.py creds.json --year 2025 --countries --monthly --country China # month x country
```

Results are printed as JSON. Dates are inclusive and in the GA4 property's time zone.

## `plot_country_monthly.py`

Plots monthly GA4 active users for the EO14117 jurisdictions (the Figure 2 country panel), using the same data and filters as `ga4_metrics.py`. China is drawn in its own panel below the smaller jurisdictions because its counts are much larger. The plotted values are also written to a CSV next to the image.

```
pip install google-analytics-data google-auth matplotlib
python plot_country_monthly.py creds.json --start-date 2025-01-01 --end-date 2025-12-31 \
    --mark-date 2025-04-14 --out figure2b.png
```

Use `--top-countries` to change which jurisdictions appear in the top panel.
