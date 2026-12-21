"""4.1 Identity, interoperability, citation: every citation number in the section.

Supersedes 4.1-datacite-synapse-miner-stats.py. Three sources of citation evidence:
  * DataCite: formal citations of Synapse DOIs (prefix 10.7303, client sagebio.synapse)
  * Make Data Count / Digital Science open data citations: article-to-dataset links text-mined
    from full text, labelled Primary (data generated for the article), Secondary (reuse of
    existing data) or Unclassified. Released monthly; each release is a fixed snapshot.
  * Europe PMC open-access text mining for bare synIDs (Synapse table syn66047076)

Scope used for the paper: DOIs minted before DATE_ANCHOR (same anchor as synapse_usage.sql)
whose Synapse object is still live and publicly readable. Liveness is checked anonymously
against the Synapse REST API: 200 = live and public, 403 = exists but not public, 404 = deleted.

What is and is not reproducible on a re-run:
  * an MDC release never changes, so its counts reproduce exactly
  * DataCite citation counts and Synapse object status are read live and drift over time;
    the retrieval date is printed and saved with the results

Usage:
    python 4.1-citations.py                      # MDC release in MDC_RELEASE
    python 4.1-citations.py --release 202610     # any monthly release, e.g. to compare
    python 4.1-citations.py --mdc-file data_citations_202610.csv.zip   # a release file you already have
    python 4.1-citations.py --skip-europepmc     # skip the step that needs a Synapse login

Releases posted on makedatacount.org (MDC_ZIP_URLS) download directly. Every other release is
read from the public BigQuery table, which is free but needs a one-time Google sign-in:
    pip install google-cloud-bigquery pydata-google-auth
The filtered Synapse rows of each release are cached in OUT_DIR/cache, so later runs are fast.
"""

import argparse
import collections
import csv
import datetime
import io
import json
import re
import sys
import tempfile
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import requests

DATACITE_API = "https://api.datacite.org"
DATACITE_CLIENT = "sagebio.synapse"  # owns prefix 10.7303
SYNAPSE_API = "https://repo-prod.prod.sagebase.org/repo/v1"
SYNAPSE_PREFIX = "10.7303/"
# Same DATE_ANCHOR as synapse_usage.sql, and exclusive like it: only DOIs minted before this day
# (UTC) are in scope
DATE_ANCHOR = "2025-08-07"
ANCHOR_START = f"{DATE_ANCHOR}T00:00:00Z"

MDC_RELEASE = "202611"  # the release the paper cites
MDC_BQ_PROJECT = "ds-make-data-count"
MDC_BQ_DATASET = "public"
# Releases Make Data Count posts as a file on https://makedatacount.org/data-citation/
MDC_ZIP_URLS = {
    "202610": "https://makedatacount.org/wp-content/uploads/2026/10/data_citations_202610.csv.zip",
}
MDC_COLUMNS = [
    "publication_doi", "dataset_id", "dataset_id_type", "repository", "citation_type", "release",
]
EUROPEPMC_SYNID_TABLE = "syn66047076"

OUT_DIR = Path("citations_output")
# makedatacount.org refuses the default python-requests User-Agent
USER_AGENT = "synapse-paper-citations/1.0"

# Preprint servers by DOI prefix. bioRxiv/medRxiv moved from 10.1101 to openRxiv's 10.64898 in
# 2025; 10.1101 is also used by Cold Spring Harbor journals (10.1101/gr..., 10.1101/gad...), so
# only the numeric bioRxiv-style suffixes count as preprints.
PREPRINT_PATTERNS = [
    (r"10\.1101/(\d{6}|\d{4}\.\d{2}\.\d{2}\.)", "bioRxiv/medRxiv"),
    (r"10\.64898/", "bioRxiv/medRxiv (openRxiv)"),
    (r"10\.48550/", "arXiv"),
    (r"10\.21203/", "Research Square"),
    (r"10\.2139/", "SSRN"),
    (r"10\.20944/", "Preprints.org"),
    (r"10\.36227/", "TechRxiv"),
    (r"10\.22541/", "Authorea"),
    (r"10\.31219/", "OSF Preprints"),
    (r"10\.3123[45]/", "PsyArXiv"),
    (r"10\.26434/", "ChemRxiv"),
    (r"10\.32942/", "EcoEvoRxiv"),
    (r"10\.1002/essoar", "ESS Open Archive"),
    (r"10\.5194/egusphere", "EGUsphere"),
]


def preprint_server(doi):
    for pattern, server in PREPRINT_PATTERNS:
        if re.match(pattern, doi):
            return server
    return ""


def get_json(url, params=None, retries=6):
    """GET with backoff; DataCite rate limits at ~50 requests/min for anonymous clients."""
    for attempt in range(retries):
        try:
            response = requests.get(
                url, params=params, headers={"Accept": "application/vnd.api+json"}, timeout=60
            )
        except requests.RequestException:
            time.sleep(2**attempt)
            continue
        if response.status_code in (429, 500, 502, 503, 504):
            time.sleep(2**attempt)
            continue
        response.raise_for_status()
        return response.json()
    raise RuntimeError(f"Kept failing after {retries} attempts: {url}")


# ---------------------------------------------------------------------------- DataCite


def synapse_object(doi, url):
    """The Synapse entity a DOI stands for, or None if the DOI is for something else.

    Entity DOIs are 10.7303/synXXX or versioned 10.7303/synXXX.N. Portal-resource DOIs
    (10.7303/9618239) point at a portal study, whose synID is in the DOI's target URL. The rest
    (10.7303/synapse, portal websites, GitHub repositories) are not Synapse objects.
    """
    suffix = doi.split("/", 1)[1]
    match = re.fullmatch(r"(syn\d+)(\.\d+)?", suffix)
    if match:
        return match.group(1), "entity"
    if "type=PORTAL_RESOURCE" in (url or ""):
        match = re.search(r"syn\d+", url)
        if match:
            return match.group(0), "portal_study"
    return None, "not_a_synapse_object"


def get_synapse_dois():
    """Every DOI DataCite holds for the Synapse client, newest first (cursor pagination)."""
    url = f"{DATACITE_API}/dois"
    params = {"client-id": DATACITE_CLIENT, "page[size]": 1000, "page[cursor]": 1}
    dois = []
    total = None
    while url:
        page = get_json(url, params)
        total = page["meta"]["total"]
        for record in page["data"]:
            attributes = record["attributes"]
            doi = attributes["doi"].lower()
            titles = attributes.get("titles") or [{}]
            synid, kind = synapse_object(doi, attributes.get("url"))
            dois.append(
                {
                    "doi": doi,
                    "synid": synid or "",
                    "kind": kind,
                    "title": (titles[0].get("title") or "").replace("\n", " ").strip(),
                    "created": attributes.get("created"),
                    "minted_by_anchor": attributes.get("created") < ANCHOR_START,
                    "citation_count": attributes.get("citationCount") or 0,
                    "url": attributes.get("url"),
                }
            )
        if not page["data"]:
            break
        # Follow the next link as given: it carries the cursor already encoded
        url, params = (page.get("links") or {}).get("next"), None
    if len(dois) != total:
        raise RuntimeError(f"DataCite reported {total} DOIs but paging returned {len(dois)}")
    return dois


def get_citing_dois(doi):
    """The citing DOIs only appear on the single-DOI endpoint, as a relationship."""
    record = get_json(f"{DATACITE_API}/dois/{doi}")["data"]
    citations = (record.get("relationships") or {}).get("citations") or {}
    return [item["id"].lower() for item in citations.get("data") or []]


# ---------------------------------------------------------------------------- Synapse

_local = threading.local()


def entity_status(synid):
    """Anonymous GET /entity: 200 = live and public, 403 = not public, 404 = deleted."""
    session = getattr(_local, "session", None) or requests.Session()
    _local.session = session
    for attempt in range(6):
        try:
            response = session.get(f"{SYNAPSE_API}/entity/{synid}", timeout=60)
        except requests.RequestException:
            time.sleep(2**attempt)
            continue
        if response.status_code in (429, 500, 502, 503, 504):
            time.sleep(2**attempt)
            continue
        return synid, {200: "live_public", 403: "not_public", 404: "deleted"}.get(
            response.status_code, f"http_{response.status_code}"
        )
    raise RuntimeError(f"Synapse kept failing for {synid}")


def get_entity_statuses(synids):
    with ThreadPoolExecutor(4) as pool:
        return dict(pool.map(entity_status, sorted(synids)))


# ---------------------------------------------------------------------------- Make Data Count


def synapse_rows(reader):
    """Keep the rows whose dataset is a Synapse DOI; return them with the release's row count."""
    rows, total = [], 0
    for row in reader:
        total += 1
        dataset_id = (row["dataset_id"] or "").strip().lower()
        if dataset_id.startswith(SYNAPSE_PREFIX):
            rows.append({column: (row[column] or "").strip() for column in MDC_COLUMNS})
    return rows, total


def read_mdc_file(path):
    """A release CSV, or the zip Make Data Count posts it in."""
    path = Path(path)
    if path.suffix == ".zip":
        with zipfile.ZipFile(path) as archive:
            members = [
                name for name in archive.namelist()
                if name.endswith(".csv") and not name.startswith("__MACOSX")
            ]
            if len(members) != 1:
                raise RuntimeError(f"Expected one CSV in {path}, found {members}")
            with archive.open(members[0]) as raw:
                return synapse_rows(csv.DictReader(io.TextIOWrapper(raw, encoding="utf-8")))
    with open(path, newline="", encoding="utf-8") as handle:
        return synapse_rows(csv.DictReader(handle))


def download_mdc_zip(url):
    with tempfile.TemporaryDirectory() as tmp:
        path = Path(tmp) / url.rsplit("/", 1)[-1]
        with requests.get(url, stream=True, timeout=120, headers={"User-Agent": USER_AGENT}) as response:
            response.raise_for_status()
            with open(path, "wb") as handle:
                for chunk in response.iter_content(1 << 20):
                    handle.write(chunk)
        return read_mdc_file(path)


def read_mdc_bigquery(release):
    """Read a release from the public BigQuery table: free, needs a Google sign-in, ~12 minutes."""
    try:
        import google.auth
        from google.auth.exceptions import DefaultCredentialsError
        from google.cloud import bigquery
    except ImportError:
        sys.exit(
            f"Release {release} is only on BigQuery. Run: pip install google-cloud-bigquery "
            "pydata-google-auth, or pass --mdc-file with a release file you already have."
        )
    scopes = ["https://www.googleapis.com/auth/bigquery"]
    try:
        credentials, _ = google.auth.default(scopes=scopes)
    except DefaultCredentialsError:
        import pydata_google_auth

        print("Signing in to Google to read the public BigQuery table (a browser window opens).")
        credentials = pydata_google_auth.get_user_credentials(scopes)
    # Reading table rows runs no query job, so nothing is billed to any project
    client = bigquery.Client(project=MDC_BQ_PROJECT, credentials=credentials)
    changelog = client.get_table(f"{MDC_BQ_PROJECT}.{MDC_BQ_DATASET}.release_changelog")
    entries = {
        row["release"]: dict(row.items())
        for row in client.list_rows(changelog)
        if row.get("release")
    }
    if release not in entries:
        sys.exit(f"Release {release} not in the changelog; available: {sorted(entries)}")
    entry = entries[release]
    table = client.get_table(
        f"{MDC_BQ_PROJECT}.{MDC_BQ_DATASET}.{entry['snapshot_table'].split('.')[-1]}"
    )
    missing = set(MDC_COLUMNS) - {field.name for field in table.schema}
    if missing:
        raise RuntimeError(f"{table.table_id} lacks expected columns {sorted(missing)}")
    print(f"  reading {table.num_rows:,} rows of {table.table_id} from BigQuery")
    rows = (
        dict(row.items())
        for row in client.list_rows(
            table,
            selected_fields=[field for field in table.schema if field.name in MDC_COLUMNS],
            page_size=50_000,
        )
    )
    kept, total = synapse_rows(rows)
    expected = entry.get("row_count") or table.num_rows
    if total != expected:
        raise RuntimeError(f"Read {total:,} rows of release {release}, changelog says {expected:,}")
    return kept, total


def load_mdc_release(release, mdc_file, cache_dir):
    """The Synapse rows of one release, from cache, a local file, a posted zip, or BigQuery."""
    cache = cache_dir / f"mdc_{release}_synapse_rows.csv"
    meta = cache.with_suffix(".json")
    if cache.exists() and meta.exists() and not mdc_file:
        with open(cache, newline="") as handle:
            rows = list(csv.DictReader(handle))
        total = json.loads(meta.read_text())["release_rows"]
        print(f"  cached Synapse rows of release {release}: {cache}")
    else:
        if mdc_file:
            rows, total = read_mdc_file(mdc_file)
        elif release in MDC_ZIP_URLS:
            print(f"  downloading {MDC_ZIP_URLS[release]}")
            rows, total = download_mdc_zip(MDC_ZIP_URLS[release])
        else:
            rows, total = read_mdc_bigquery(release)
        cache_dir.mkdir(parents=True, exist_ok=True)
        with open(cache, "w", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=MDC_COLUMNS)
            writer.writeheader()
            writer.writerows(rows)
        meta.write_text(json.dumps({"release": release, "release_rows": total}))
    releases = {row["release"] for row in rows}
    if releases - {release}:
        raise RuntimeError(f"Asked for release {release} but the rows are from {sorted(releases)}")
    for row in rows:
        row["publication_doi"] = row["publication_doi"].lower()
        row["dataset_id"] = row["dataset_id"].lower()
    return rows, total


# ---------------------------------------------------------------------------- Europe PMC


def europepmc_stats():
    import synapseclient

    syn = synapseclient.login(silent=True)
    result = syn.tableQuery(
        f"SELECT count(distinct pmcid), count(distinct synid) FROM {EUROPEPMC_SYNID_TABLE}"
    ).asDataFrame()
    publications, synids = (int(value) for value in result.iloc[0])
    return {"publications": publications, "synids": synids}


# ---------------------------------------------------------------------------- analysis


def counter(values):
    return dict(collections.Counter(values).most_common())


def describe_links(rows):
    return {
        "links": len(rows),
        "publications": len({row["publication_doi"] for row in rows}),
        "dois": len({row["dataset_id"] for row in rows}),
        "synapse_objects": len({row["synid"] for row in rows if row["synid"]}),
        "by_citation_type": counter(row["citation_type"] for row in rows),
        "preprint_publications": len(
            {row["publication_doi"] for row in rows if row["preprint_server"]}
        ),
    }


def write_csv(path, rows, fieldnames):
    with open(path, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--release", default=MDC_RELEASE, help="MDC release, e.g. 202611")
    parser.add_argument("--mdc-file", help="local release file (.csv or the posted .csv.zip)")
    parser.add_argument("--out-dir", type=Path, default=OUT_DIR)
    parser.add_argument("--skip-europepmc", action="store_true", help="skip the Synapse login step")
    args = parser.parse_args()
    args.out_dir.mkdir(parents=True, exist_ok=True)
    retrieved = datetime.date.today().isoformat()
    summary = {"retrieved": retrieved, "date_anchor": DATE_ANCHOR, "mdc_release": args.release}

    print(f"Make Data Count release {args.release}")
    mdc, release_rows = load_mdc_release(args.release, args.mdc_file, args.out_dir / "cache")

    print("DataCite: listing every Synapse DOI")
    dois = get_synapse_dois()
    by_doi = {doi["doi"]: doi for doi in dois}
    minted = [doi for doi in dois if doi["minted_by_anchor"]]

    for row in mdc:
        doi = by_doi.get(row["dataset_id"])
        row["synid"] = doi["synid"] if doi else ""
        row["doi_kind"] = doi["kind"] if doi else "not_in_datacite"
        row["doi_created"] = doi["created"] if doi else ""
        row["minted_by_anchor"] = bool(doi and doi["minted_by_anchor"])
        row["preprint_server"] = preprint_server(row["publication_doi"])

    synids = {doi["synid"] for doi in minted if doi["synid"]}
    synids |= {row["synid"] for row in mdc if row["synid"]}
    print(f"Synapse: checking {len(synids):,} objects anonymously")
    status = get_entity_statuses(synids)
    for record in dois:
        record["object_status"] = status.get(record["synid"], "") if record["synid"] else (
            "not_a_synapse_object"
        )
    for row in mdc:
        row["object_status"] = status.get(row["synid"], "") if row["synid"] else row["doi_kind"]
        row["in_scope"] = row["minted_by_anchor"] and row["object_status"] == "live_public"

    print("DataCite: fetching citing works of cited DOIs minted by the anchor")
    datacite = []
    for doi in sorted(minted, key=lambda d: -d["citation_count"]):
        if doi["citation_count"]:
            for citing in get_citing_dois(doi["doi"]):
                datacite.append(
                    {
                        "doi": doi["doi"],
                        "synid": doi["synid"],
                        "citing_doi": citing,
                        "object_status": doi["object_status"],
                    }
                )

    # ---- DataCite
    live = [doi for doi in minted if doi["object_status"] == "live_public"]
    datacite_live = [c for c in datacite if c["object_status"] == "live_public"]
    top = collections.Counter(c["doi"] for c in datacite_live).most_common(10)
    summary["datacite"] = {
        "dois_all_time": len(dois),
        "dois_minted_by_anchor": len(minted),
        "minted_by_anchor_by_status": counter(doi["object_status"] for doi in minted),
        "live_public_dois": len(live),
        "live_public_objects": len({doi["synid"] for doi in live}),
        "citations": len(datacite),
        "citations_sum_of_counts": sum(doi["citation_count"] for doi in minted),
        "citations_on_live_public": len(datacite_live),
        "cited_live_public_dois": len({c["doi"] for c in datacite_live}),
        "distinct_citing_works_on_live_public": len({c["citing_doi"] for c in datacite_live}),
        "top_cited": [[doi, n, by_doi[doi]["title"]] for doi, n in top],
    }

    # ---- Make Data Count
    scoped = [row for row in mdc if row["in_scope"]]
    scoped_journal = [row for row in scoped if not row["preprint_server"]]
    pairs = collections.Counter((row["publication_doi"], row["dataset_id"]) for row in mdc)
    top_mdc = collections.Counter(row["dataset_id"] for row in scoped).most_common(10)
    summary["mdc"] = {
        "release_rows": release_rows,
        "all": describe_links(mdc),
        "preprints_by_server": counter(
            server
            for _, server in {(row["publication_doi"], row["preprint_server"]) for row in mdc}
            if server
        ),
        "checks": {
            "dataset_id_type": counter(row["dataset_id_type"] for row in mdc),
            "repository": counter(row["repository"] for row in mdc),
            "duplicate_pairs": sum(n > 1 for n in pairs.values()),
            "dois_not_in_datacite": sorted(
                {row["dataset_id"] for row in mdc if row["doi_kind"] == "not_in_datacite"}
            ),
            "publications_that_are_synapse_dois": len(
                {row["publication_doi"] for row in mdc if row["publication_doi"].startswith(SYNAPSE_PREFIX)}
            ),
        },
        "excluded": {
            "minted_after_anchor": describe_links([row for row in mdc if not row["minted_by_anchor"]]),
            "minted_by_anchor_not_live_public": describe_links(
                [row for row in mdc if row["minted_by_anchor"] and not row["in_scope"]]
            ),
        },
        "in_scope": describe_links(scoped),
        "in_scope_excluding_preprints": describe_links(scoped_journal),
        "in_scope_publications_with_reuse": len(
            {row["publication_doi"] for row in scoped if row["citation_type"] == "Secondary"}
        ),
        "top_linked_in_scope": [
            [
                doi,
                n,
                sum(r["dataset_id"] == doi and r["citation_type"] == "Secondary" for r in scoped),
                by_doi.get(doi, {}).get("title", ""),
            ]
            for doi, n in top_mdc
        ],
    }

    # ---- DataCite and MDC together, both in scope: same unit (a work citing a DOI)
    mdc_pairs = {(row["dataset_id"], row["publication_doi"]) for row in scoped}
    datacite_pairs = {(c["doi"], c["citing_doi"]) for c in datacite_live}
    union = mdc_pairs | datacite_pairs
    summary["datacite_and_mdc"] = {
        "datacite_links": len(datacite_pairs),
        "mdc_links": len(mdc_pairs),
        "in_both": len(mdc_pairs & datacite_pairs),
        "datacite_only": len(datacite_pairs - mdc_pairs),
        "union_links": len(union),
        "union_citing_works": len({work for _, work in union}),
        "union_dois": len({doi for doi, _ in union}),
    }

    # ---- Europe PMC bare synIDs (cannot be added to the DOI-based counts: they overlap)
    if not args.skip_europepmc:
        try:
            summary["europepmc_synids"] = europepmc_stats()
        except Exception as error:  # noqa: BLE001 - report and keep the rest of the results
            print(f"Europe PMC step skipped: {error}")

    write_csv(
        args.out_dir / "datacite_dois.csv",
        dois,
        ["doi", "synid", "kind", "object_status", "minted_by_anchor", "created", "citation_count",
         "title", "url"],
    )
    write_csv(
        args.out_dir / "datacite_citations.csv",
        datacite,
        ["doi", "synid", "citing_doi", "object_status"],
    )
    write_csv(
        args.out_dir / f"mdc_{args.release}_synapse_citations.csv",
        mdc,
        MDC_COLUMNS + ["synid", "doi_kind", "doi_created", "minted_by_anchor", "object_status",
                       "in_scope", "preprint_server"],
    )
    summary_path = args.out_dir / f"summary_{args.release}.json"
    summary_path.write_text(json.dumps(summary, indent=2))
    report(summary)
    print(f"\nWrote {args.out_dir}/: datacite_dois.csv, datacite_citations.csv, "
          f"mdc_{args.release}_synapse_citations.csv, {summary_path.name}")


def report(s):
    d, m, both = s["datacite"], s["mdc"], s["datacite_and_mdc"]
    scope = f"minted before {s['date_anchor']}, object live and public"
    print(f"\n==== DataCite (retrieved {s['retrieved']}) ====")
    print(f"Synapse DOIs, all time: {d['dois_all_time']:,}")
    print(f"Minted before {s['date_anchor']}: {d['dois_minted_by_anchor']:,}")
    for status, n in d["minted_by_anchor_by_status"].items():
        print(f"    {status}: {n:,}")
    print(f"Live and public: {d['live_public_dois']:,} DOIs for {d['live_public_objects']:,} objects")
    print(f"Citations of DOIs minted by the anchor: {d['citations']:,} "
          f"(sum of citationCount: {d['citations_sum_of_counts']:,})")
    print(f"    on live, public objects: {d['citations_on_live_public']:,} citations of "
          f"{d['cited_live_public_dois']:,} DOIs from {d['distinct_citing_works_on_live_public']:,} "
          "distinct works")
    print("Most cited:")
    for doi, n, title in d["top_cited"]:
        print(f"    {doi:30} {n:4}  {title[:60]}")

    a = m["all"]
    print(f"\n==== Make Data Count release {s['mdc_release']} ({m['release_rows']:,} rows in release) ====")
    print(f"All Synapse links: {a['links']:,} links from {a['publications']:,} publications "
          f"({a['preprint_publications']:,} preprints) to {a['dois']:,} DOIs")
    print(f"    by type: {a['by_citation_type']}")
    print(f"    preprints by server: {m['preprints_by_server']}")
    c = m["checks"]
    print(f"Checks: duplicate pairs {c['duplicate_pairs']}, DOIs not in DataCite "
          f"{len(c['dois_not_in_datacite'])}, self-citations {c['publications_that_are_synapse_dois']}, "
          f"id types {c['dataset_id_type']}, repositories {c['repository']}")
    for label, e in m["excluded"].items():
        print(f"Excluded, {label.replace('_', ' ')}: {e['links']:,} links to {e['dois']:,} DOIs")
    for label, key in (("In scope", "in_scope"), ("In scope, journal articles only", "in_scope_excluding_preprints")):
        e = m[key]
        print(f"{label} ({scope}): {e['links']:,} links from {e['publications']:,} publications "
              f"to {e['dois']:,} DOIs; by type {e['by_citation_type']}")
    print(f"In-scope publications with at least one reuse (Secondary) link: "
          f"{m['in_scope_publications_with_reuse']:,}")
    print("Most linked in scope (links, of which Secondary):")
    for doi, n, secondary, title in m["top_linked_in_scope"]:
        print(f"    {doi:30} {n:4} {secondary:4}  {title[:60]}")

    print(f"\n==== DataCite and MDC together ({scope}) ====")
    print(f"DataCite {both['datacite_links']:,} links, MDC {both['mdc_links']:,}, in both "
          f"{both['in_both']:,}, DataCite only {both['datacite_only']:,}")
    print(f"Union: {both['union_links']:,} links from {both['union_citing_works']:,} works to "
          f"{both['union_dois']:,} DOIs")

    if "europepmc_synids" in s:
        e = s["europepmc_synids"]
        print(f"\n==== Europe PMC bare synIDs ({EUROPEPMC_SYNID_TABLE}) ====")
        print(f"{e['synids']:,} synIDs across {e['publications']:,} publications "
              "(overlaps the DOI counts above; do not add)")


if __name__ == "__main__":
    main()
