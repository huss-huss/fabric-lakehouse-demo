# Fabric Lakehouse Demo: medallion pipeline, data-quality checks, Power BI RLS

[![CI](https://github.com/huss-huss/fabric-lakehouse-demo/actions/workflows/ci.yml/badge.svg)](https://github.com/huss-huss/fabric-lakehouse-demo/actions/workflows/ci.yml)

A small, complete Microsoft Fabric project for programme reporting in a health-services NGO network: monthly clinic
reports go from raw files to a governed Power BI semantic model where each user only sees their own region or country.

- **Bronze → Silver → Gold** lakehouse on PySpark + Delta Lake (Fabric Runtime 1.3: Spark 3.5, Delta 3.2, Python 3.11)
- **Python data-quality framework**: row checks with a quarantine table and reasons, blocking table checks, results logged to a Delta table per run
- **Incremental and idempotent**: new files only, latest correction per business key, Delta `MERGE` upserts
- **Power BI semantic model in TMDL** (Direct Lake) with star schema, DAX measures and **dynamic row-level security**
- **Git-first**: `fabric/` and `fabric-stage2/` use Fabric's Git-integration item format, so the workspace can be synced from this repo
- **Tested**: 13 pytest tests (quality rules, end-to-end pipeline, re-run idempotency, incremental merge, RLS rule) and CI on GitHub Actions

All data is synthetic and aggregate (no client-level records, no personal data).

## Architecture

```mermaid
flowchart LR
  subgraph Landing["Files/landing (CSV drops)"]
    A1[member_associations.csv]
    A2[services.csv]
    A3[service_delivery_YYYY_MM.csv]
  end
  subgraph Bronze["Bronze (Delta, raw strings + lineage)"]
    B[bronze_*]
  end
  subgraph Silver["Silver (typed, validated, de-duplicated)"]
    S1[silver_service_delivery<br/>MERGE on business key]
    S2[silver_quarantine<br/>failed rows + reasons]
    S3[silver_dq_results<br/>one row per check per run]
  end
  subgraph Gold["Gold (star schema)"]
    G1[fact_service_delivery]
    G2[dim_member_association / dim_service / dim_date]
    G3[agg_programme_month]
    G4[security_user_access]
  end
  PBI[Power BI semantic model<br/>Direct Lake + dynamic RLS]
  Landing --> Bronze --> Silver --> Gold --> PBI
```

Orchestration in Fabric: `pl_medallion_daily` runs `nb_01_bronze_ingest → nb_02_silver_validate → nb_03_gold_star_schema`,
passing `@pipeline().RunId` so every row and every DQ result is traceable to one run.

## Data-quality rules

| Layer | Check | Severity | On failure |
|---|---|---|---|
| Silver | not null: report month, clinic, submitted_at | error | row → quarantine |
| Silver | type casts (dates, counts) succeed | error | row → quarantine |
| Silver | clients_served between 0 and 100,000 | error | row → quarantine |
| Silver | age group / channel in accepted values | error | row → quarantine |
| Silver | programme and service codes exist in reference data | error | row → quarantine |
| Silver | clinic code belongs to its programme | warn | logged only |
| Silver | one row per business key; min row count | error | **run stops before gold** |
| Gold | every fact row joins to its dimensions | error | **run stops** |

The source generator injects ~3% bad rows on purpose (unknown codes, negative counts, missing clinics, bad age groups,
duplicate submissions, late corrections). Sample local run over 12 months:

```
bronze rows landed: {'member_associations': 10, 'services': 8, 'service_delivery': 10183}
  QUAR  silver_service_delivery  not_null:clinic_code                     50 / 10183
  QUAR  silver_service_delivery  in_range:clients_served                  62 / 10183
  QUAR  silver_service_delivery  accepted_values:age_group                49 / 10183
  QUAR  silver_service_delivery  references:service_code->service_code    99 / 10183
  PASS  silver_service_delivery  unique:<business key>                     0 / 9765
  PASS  gold_fact_service_delivery fk:dimensions                           0 / 9765
  gold_fact_service_delivery: 9765 rows   gold_agg_programme_month: 120 rows
Quarantined rows this run: 256
```

## Row-level security

`security_user_access` maps a user (Entra ID UPN) to a region and programme; `*` means all. The role
**Programme access (dynamic)** filters `dim_member_association` with `USERPRINCIPALNAME()`, and the filter flows to the
fact table through the star schema:

| User | Sees |
|---|---|
| africa.lead@contoso.org | the 4 Africa programmes |
| ethiopia.officer@contoso.org | Ethiopia only |
| global.analyst@contoso.org | everything |
| anyone not mapped | nothing |

There is also a static role (**Africa only**) as the simple example. The same rule is mirrored in Python
(`src/lakehouse/rls.py`) and unit-tested, so a change to the access logic is caught in CI.

## Run locally

Needs Java 17 or 21 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run python -m lakehouse.pipeline      # generate 12 months, run bronze -> silver -> gold, print DQ summary
uv run pytest                            # 13 tests
```

Output lands in `data/lakehouse/` with the same `Files/` and `Tables/` layout as a Fabric lakehouse.

## Deploy to Microsoft Fabric

Two stages, because the pipeline and the semantic model need ids that only exist after the lakehouse is created.

**Stage 1: lakehouse + notebooks (Git sync of `fabric/`)**
1. Create a workspace on a Fabric trial or F-SKU capacity.
2. *Workspace settings → Git integration → GitHub*, connect this repo, branch `main`, folder `fabric`, then *Sync*.
   This creates the `lh_programmes` lakehouse and the four notebooks.
3. Build the wheel (`uv build`) and upload `dist/fabric_lakehouse_demo-*.whl` to the lakehouse under `Files/wheels/`.
4. Open each notebook, attach `lh_programmes` as its default lakehouse, and run `nb_00 → nb_01 → nb_02 → nb_03`.

**Stage 2: pipeline + semantic model (`fabric-stage2/`)**
5. Fill in the real ids: the notebook and workspace ids in `pl_medallion_daily.DataPipeline/pipeline-content.json`
   and the lakehouse SQL endpoint in `ProgrammeKPIs.SemanticModel/definition/expressions.tmdl`.
6. Move both folders into `fabric/`, commit, and *Update all* from the workspace's Source control panel.
7. Add users to the RLS role on the semantic model and check it with *View as role*.

## Repository layout

```
src/lakehouse/        pipeline package (same code runs locally and in Fabric notebooks)
  generate.py         synthetic source extracts with injected data problems
  bronze.py           incremental raw ingest with lineage columns
  silver.py           typing, DQ checks, quarantine, de-dup, Delta MERGE
  gold.py             star schema, KPI aggregate, RLS access table
  quality.py          data-quality framework
  rls.py              Python mirror of the DAX RLS rule
fabric/               Fabric Git-integration items, stage 1
  lh_programmes.Lakehouse
  nb_0*.Notebook      thin notebooks calling the package
fabric-stage2/        items that need workspace ids first
  pl_medallion_daily.DataPipeline
  ProgrammeKPIs.SemanticModel   TMDL: tables, measures, relationships, RLS roles
tests/                pytest: quality rules, end-to-end, idempotency, incremental, RLS
```

## Status

- Pipeline, data-quality checks and tests: run and pass locally on Spark 3.5 + Delta 3.2.
- Fabric items and the TMDL semantic model are written in Fabric's Git format but **have not yet been synced into a live Fabric workspace**; expect small fixes on first import (notebook ids in the pipeline, SQL endpoint in the model).
