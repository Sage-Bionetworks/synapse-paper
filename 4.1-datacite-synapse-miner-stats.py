"""4.1 Identity, interoperability, citation.

Two sources of citation evidence:
  * Europe PMC open-access text mining for bare synIDs (Synapse table syn66047076)
  * DataCite for formal citations of Synapse DOIs (prefix 10.7303, client sagebio.synapse)
"""

import csv
import time

import requests

DATACITE_API = "https://api.datacite.org"
DATACITE_CLIENT = "sagebio.synapse"  # owns prefix 10.7303
# Same DATE_ANCHOR as synapse_usage.sql: only DOIs created on or before this day count
DATE_ANCHOR = "2025-08-07"
DOI_CSV = "datacite_synapse_dois.csv"
CITATION_CSV = "datacite_synapse_citations.csv"


def get_json(url, params=None, retries=5):
    """GET with backoff; DataCite rate limits at ~50 requests/min for anonymous clients."""
    for attempt in range(retries):
        response = requests.get(
            url, params=params, headers={"Accept": "application/vnd.api+json"}, timeout=60
        )
        if response.status_code in (429, 500, 502, 503, 504):
            time.sleep(2**attempt)
            continue
        response.raise_for_status()
        return response.json()
    raise RuntimeError(f"DataCite kept failing after {retries} attempts: {url}")


def get_synapse_dois():
    """Page through every Synapse DOI created on or before DATE_ANCHOR, newest first."""
    dois = []
    cursor = 1
    while True:
        page = get_json(
            f"{DATACITE_API}/dois",
            {
                "client-id": DATACITE_CLIENT,
                "query": f"created:[* TO {DATE_ANCHOR}T23:59:59Z]",
                "page[size]": 1000,
                "page[cursor]": cursor,
            },
        )
        for record in page["data"]:
            attributes = record["attributes"]
            doi = attributes["doi"]
            titles = attributes.get("titles") or [{}]
            dois.append(
                {
                    # DOIs are versioned as 10.7303/synXXXXXXX.N; keep the entity too
                    "doi": doi,
                    "synid": doi.split("/")[-1].split(".")[0],
                    "title": (titles[0].get("title") or "").replace("\n", " ").strip(),
                    "publication_year": attributes.get("publicationYear"),
                    "created": attributes.get("created"),
                    "registered": attributes.get("registered"),
                    "citation_count": attributes.get("citationCount") or 0,
                    "reference_count": attributes.get("referenceCount") or 0,
                    "view_count": attributes.get("viewCount") or 0,
                    "download_count": attributes.get("downloadCount") or 0,
                    "url": attributes.get("url"),
                }
            )
        if not page["data"] or len(dois) >= page["meta"]["total"]:
            break
        # DataCite hands the next cursor back in the links, not as a page number
        next_link = (page.get("links") or {}).get("next")
        if not next_link:
            break
        cursor = next_link.split("page%5Bcursor%5D=")[-1].split("&")[0]
    return dois


def get_citing_dois(doi):
    """The citing DOIs only appear on the single-DOI endpoint, as a relationship."""
    record = get_json(f"{DATACITE_API}/dois/{doi}")["data"]
    citations = (record.get("relationships") or {}).get("citations") or {}
    return [item["id"] for item in citations.get("data") or []]


def datacite_stats():
    dois = get_synapse_dois()
    cited = sorted(
        (d for d in dois if d["citation_count"] > 0),
        key=lambda d: d["citation_count"],
        reverse=True,
    )

    citations = []
    for doi in cited:
        for citing_doi in get_citing_dois(doi["doi"]):
            citations.append({"doi": doi["doi"], "synid": doi["synid"], "citing_doi": citing_doi})

    with open(DOI_CSV, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(dois[0].keys()))
        writer.writeheader()
        writer.writerows(dois)
    with open(CITATION_CSV, "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["doi", "synid", "citing_doi"])
        writer.writeheader()
        writer.writerows(citations)

    total_citations = sum(d["citation_count"] for d in dois)
    print(f"Synapse DOIs created on or before {DATE_ANCHOR}: {len(dois):,}")
    print(f"Distinct synIDs with a DOI: {len({d['synid'] for d in dois}):,}")
    print(f"DOIs with >=1 DataCite citation: {len(cited):,}")
    print(f"Distinct synIDs with >=1 citation: {len({d['synid'] for d in cited}):,}")
    print(f"Total DataCite citations: {total_citations:,}")
    print(f"Distinct citing works: {len({c['citing_doi'] for c in citations}):,}")
    print("\nTop 10 most cited Synapse DOIs:")
    for doi in cited[:10]:
        print(f"  {doi['doi']}\t{doi['citation_count']}\t{doi['title'][:60]}")
    print(f"\nWrote {DOI_CSV} and {CITATION_CSV}")


def europepmc_stats():
    import synapseclient

    syn = synapseclient.login()
    # As of August 29, 2026, Researchers also cite the bare synID: 2,462 synIDs appear
    # across 2,891 publications in the Europe PMC open-access subset
    temp = syn.tableQuery("SELECT count(distinct pmcid), count(distinct synid) FROM syn66047076")
    print(temp.asDataFrame())


if __name__ == "__main__":
    datacite_stats()
    europepmc_stats()
