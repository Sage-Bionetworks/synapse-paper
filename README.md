# synapse-paper
This repository contains the code executed for the Synapse.org paper

## `synapse_usage.sql`

This SQL script was used to generate the Synapse usage and storage statistics for the manuscript. To execute the SQL script, you must be a Sage Bionetworks employee with access to our internal Snowflake data warehouse.

## `get_access_requirements.py`

This Python code can only be executed by Sage Bionetworks employees with ACT permissions (governance team). The code extracts access approval information across 13 access requirements that span 4 DCCs, and generates a CSV file with the results. This CSV can then be uploaded into Snowflake to join with the rest of the Sage data warehouse.

## `4.1-citations.py`

Produces every citation number in section 4.1 and supersedes `4.1-datacite-synapse-miner-stats.py`. It combines DataCite citations of Synapse DOIs, the Make Data Count / Digital Science open data citations release (`MDC_RELEASE`), and the Europe PMC bare-synID table (`syn66047076`). Counts are restricted to DOIs minted on or before the same `DATE_ANCHOR` as `synapse_usage.sql` whose Synapse object is still live and public.

```
pip install requests synapseclient google-cloud-bigquery pydata-google-auth
python 4.1-citations.py                     # release in MDC_RELEASE
python 4.1-citations.py --release 202610    # another release
```

Releases posted on makedatacount.org download directly. Other releases are read from the public BigQuery table, which is free but opens a Google sign-in the first time. The Europe PMC step needs a Synapse login (`~/.synapseConfig`), or pass `--skip-europepmc`. Results go to `citations_output/` (a printed summary, `summary_<release>.json` and CSVs). An MDC release never changes, so its counts reproduce exactly; DataCite citation counts, Synapse object status and the Europe PMC table are read live, so those drift between runs.
