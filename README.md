# ws_metaforge_accelerator (MDEA)

**Metadata-Driven Bronze–Silver Data Engineering Accelerator on Microsoft Fabric with Atomic SCD Type 2, Adaptive Data Quality, AI Metadata Onboarding, and a Guardrailed Audit Copilot.**

Designed and built end-to-end by **Aryan Raina** during my Data Engineering internship at **Kanini Software Solutions**.

Instead of writing separate PySpark notebooks for every incoming source file, I built **one reusable engine** driven by a single declarative JSON configuration (`metadata_config.json`) to run ingestion, cleansing, quality checks, quarantine, SCD Type 2 history, reconciliation, profiling, and auditing across multiple datasets.

---

## Architecture Overview

```mermaid
flowchart LR
    A[Source Files<br/>5 CSV + 4 JSON<br/>+ Incremental / Unseen] --> B[OneLake Landing<br/>lh_metaforge / Files]
    B --> C[NB_01<br/>metadata_config.json<br/>+ Pre-Flight Validator]
    C --> D[NB_02 Bronze<br/>Raw Strings + Batch Lineage]
    D --> E{NB_02 Silver<br/>25 Active DQ Rules}
    E -->|Valid| F[Silver Delta Tables<br/>Clean + Deduplicated]
    E -->|Fail reject rule| G[silver_rejects<br/>Rule ID + Reason + Raw JSON]
    F --> H[Atomic SCD Type 2<br/>silver_customer_history]
    F --> I[Audit & Reconciliation<br/>audit_batch_reconciliation]
    H --> I
    G --> I
    I --> J[NB_07 & NB_08<br/>HTML Data Profiler<br/>+ Read-Only Audit Copilot]
```

**Portability & Adapter Contract (`NB_00`):** I decoupled the core transformation logic from Microsoft Fabric storage paths by routing all storage and table operations through abstract `PlatformAdapter` and `LLMAdapter` contracts:
* **`FabricAdapter`** — Active runtime against OneLake `Files/` and Lakehouse Delta tables.
* **`LocalMockAdapter`** — In-memory/local stand-in for fast offline contract testing without cloud storage.
* **`AzureAdlsAdapter`** — Azure-ready extension point for ADLS Gen2 and Entra ID (planned for future live Azure deployment).
* **`LLMAdapter`** — Supports Gemini and Azure OpenAI via runtime environment variables, with automatic deterministic offline PySpark fallback when no API key is configured.

---

## Key Features

* **Declarative Metadata & Secret Scanning (`NB_01`):** Defines source formats, reader options, target tables, column mappings, load modes (`merge` / `overwrite`), SCD Type 2 settings, and 25 quality rules in JSON. Pre-flight validation catches invalid types, broken regex patterns, table collisions, and accidental embedded secrets (`6 / 6` negative smoke tests passing).
* **Raw Bronze Lineage & Idempotent Replay (`NB_02`, `NB_05`):** Ingests source columns as raw strings stamped with batch lineage metadata (`_batch_id`, `_dataset_id`, `_source_file`, `_ingestion_ts_utc`). Re-running the same data batch replaces prior Bronze rows instead of creating duplicates.
* **5 Configurable DQ Rule Types (25 Active Rules):**
  * `not_null` — Mandatory primary and foreign keys.
  * `range` — Numeric and geographic bounds (e.g., Brazil latitude/longitude).
  * `allowed_values` — Controlled vocabularies (e.g., valid order statuses).
  * `regex` — Pattern validation (e.g., 2-letter state codes).
  * `statistical_outlier` — Adaptive IQR / Z-score outlier checks against Silver history (flags extreme `price` and `payment_value` spikes as warnings without dropping genuine revenue records).
* **Quarantine Without Silent Drops:** Failing `reject` records are saved in `silver_rejects` with `rule_id`, failure reason, and raw JSON payload.
* **Atomic SCD Type 2 (`NB_02`):** Computes SHA-256 hashes of tracked customer attributes (`customer_zip_code_prefix`, `customer_city`, `customer_state`) per `customer_unique_id`, logs within-batch conflicts deterministically (`silver_customer_profile_conflicts`), and closes the prior version while inserting the new version in a **single atomic Delta `MERGE`**.
* **Fabric Data Factory Orchestration (`PL_MDEA_MASTER` & `NB_06`):** Three-activity pipeline (`Register_Batch` → `Run_Pipeline` with `stage="all"` in one Spark session → `Mark_Complete`) with lifecycle tracking in `meta_batch_control` (`PENDING → RUNNING → COMPLETED / FAILED`) and automatic failure marking on exceptions.
* **Hybrid AI Metadata Onboarding (`NB_07`):** PySpark profiles an unseen file locally (statistics + 5 sample rows only—never full raw datasets), `LLMAdapter` fixes column typos and proposes quality rules, and `validate_metadata()` runs a self-repair loop before human approval. Includes deterministic offline PySpark heuristic fallback.
* **Automatic Data Profiling & Null-Drift Tracking (`NB_07`):** Persists column statistics in `audit_data_profile` and exports an HTML scorecard to `Files/audit/profiles/` flagging `>= 5%` null drift across batches.
* **Guardrailed Natural-Language Audit Copilot (`NB_08`):** `ask_audit()` translates plain-English questions into Spark SQL grounded dynamically with `DESCRIBE TABLE`. Blocks DDL/DML keywords (`DROP`, `DELETE`, `UPDATE`, `INSERT`, `MERGE`), restricts execution to read-only `SELECT` / `WITH` queries against approved audit tables, and supports deterministic offline SQL fallback.

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| Platform & Storage | Microsoft Fabric, OneLake Lakehouse (`lh_metaforge`) |
| Processing & Tables | PySpark, Delta Lake (ACID `MERGE`), Spark SQL |
| Orchestration | Fabric Data Factory Pipeline (`PL_MDEA_MASTER`) |
| Configuration | Declarative JSON (`metadata_config.json`) |
| AI Integration | `LLMAdapter` (Gemini / Azure OpenAI REST + offline fallback) |
| Testing | Automated PySpark unit & contract suite (`NB_04_FRAMEWORK_TESTS`) |

---

## Repository Contents

| Component | Purpose |
| :--- | :--- |
| `notebooks/NB_00_ENVIRONMENT_AND_ADAPTERS` | Workspace folder setup, `PlatformAdapter` & `LLMAdapter` contracts |
| `notebooks/NB_01_METADATA_SETUP` | `metadata_config.json` generation, `validate_metadata()` gate, secret scanning, `meta_source_registry` & `meta_batch_control` |
| `notebooks/NB_02_CORE_ENGINE` | Reusable Bronze–Silver engine, 5 DQ rule types, quarantine, Atomic SCD Type 2, reconciliation |
| `notebooks/NB_03_JSON_FORMAT_TEST` | Unseen JSON dataset onboarding proof (configuration only, no engine code change) |
| `notebooks/NB_04_FRAMEWORK_TESTS` | 25 automated unit/contract tests persisted to `audit_framework_test_results` |
| `notebooks/NB_05_MASTER_EXECUTION` | Master execution (`run_pipeline()`) and idempotent replay verification |
| `notebooks/NB_06_PIPELINE_STAGE_RUNNER` | Parameterized stage dispatcher called by `PL_MDEA_MASTER` |
| `notebooks/NB_07_AI_METADATA_AND_PROFILING` | Hybrid AI metadata onboarding + HTML data profiling scorecard |
| `notebooks/NB_08_AUDIT_COPILOT` | Read-only NL-to-SQL Audit Copilot with guardrails and offline fallback |
| `pipeline/PL_MDEA_MASTER/` | Exported Fabric pipeline definition (`PL_MDEA_MASTER.json` & `manifest.json`) |
| `config/metadata_config.json` | Declarative dataset schemas, mappings, DQ rules, and SCD2 settings |
| `sample_reports/` | Sample generated HTML data profile scorecard |
| `docs/` | Project presentation deck (`.pptx`) and Fabric execution screenshots |

---

## Dataset Summary (Olist Brazilian E-Commerce)

Raw datasets are excluded from Git (download the public **Olist Brazilian E-Commerce** dataset from Kaggle and land the files under `lh_metaforge` → `Files/landing/initial/`).

| Dataset | Format | Initial Rows | Key Highlight |
| :--- | :--- | ---: | :--- |
| `olist_geolocation` | CSV | 1,000,163 | `overwrite` mode; 40 out-of-Brazil rejects + 280,000 deduped |
| `olist_order_items` | CSV | 112,650 | Adaptive IQR outlier rule on `price` |
| `olist_order_payments` | CSV | 103,886 | Adaptive IQR outlier rule on `payment_value` |
| `olist_customers` | CSV | 99,441 | `merge` + Atomic SCD Type 2 on `customer_unique_id` |
| `olist_orders` | JSON | 99,441 | `merge` on `order_id` |
| `olist_order_reviews` | CSV | 99,224 | Multiline quoted CSV reader options |
| `olist_products`, `olist_sellers`, `olist_category_translation` | JSON | 36,117 | Schema mapping & reference translation |
| **Total Initial Load** | **5 CSV / 4 JSON** | **1,550,922** | Driven by one JSON config & one engine |

* **Incremental Batch (`landing/incremental/`):** 1 customer city change (`franca → campinas`) + 5 new orders; the 7 unchanged datasets are automatically skipped.
* **Unseen Dataset Onboarding (`landing/unseen/`):** 1 unseen JSON source (5 rows) onboarded via configuration only → 4 accepted, 1 rejected (null key).

---

## Verified Execution Results

### 1. Exact Row-Count Reconciliation (`olist_geolocation`)
Formula: `Bronze Count == Silver Input` and `Silver Input == Accepted + Rejected + Deduplicated`

```text
1,000,163 (Bronze) = 720,123 (Silver) + 40 (silver_rejects) + 280,000 (Deduplicated)
Difference: 0  |  Status: PASS
```

### 2. Atomic SCD Type 2 History (`silver_customer_history`)

| `customer_unique_id` | `customer_city` | `version` | `is_current` | Status |
| :--- | :--- | :---: | :---: | :--- |
| `861eff4711a542e4b93843c6dd7febb0` | `franca` | 1 | `False` | Closed prior address |
| `861eff4711a542e4b93843c6dd7febb0` | `campinas` | 2 | `True` | Current active version |

Replaying the same batch (`batch_type="replay"`) produces **0 duplicate Silver rows** and **0 extra SCD2 versions**.

### 3. Automated Framework Tests (`NB_04_FRAMEWORK_TESTS`)

| Test Suite | Result | Coverage |
| :--- | :---: | :--- |
| `readers` | **6 / 6 PASS** | CSV, JSON, Bronze lineage |
| `quality_rules` | **10 / 10 PASS** | All 5 rule types including IQR / Z-score |
| `scd2` | **5 / 5 PASS** | Version creation, atomic `MERGE`, replay safety |
| `adapter_contract` | **4 / 4 PASS** | `FabricAdapter` & `LocalMockAdapter` parity |
| **Total** | **25 / 25 PASS** | Persisted in `audit_framework_test_results` |

*(Plus `NB_01` validator negative smoke tests: **6 / 6 PASS**.)*

---

## Presentation & Screenshots

* Presentation deck and captured Fabric execution evidence are available inside [`docs/`](docs/) and [`docs/screenshots/`](docs/screenshots/).

---

## Setup & Security (`none_embedded` Policy)

No API keys, passwords, or secrets are stored in code or JSON configs. Optional LLM calls read runtime environment variables only (see `.env.example`). Leaving keys blank runs all pipelines, metadata drafting, and Audit Copilot queries using deterministic offline fallbacks.

### Running on Microsoft Fabric
1. Create a Lakehouse named **`lh_metaforge`** inside your workspace (e.g., `ws_metaforge_accelerator`).
2. Import the notebooks from `notebooks/` (`NB_00`–`NB_08`) and pipeline `pipeline/PL_MDEA_MASTER/`.
3. Upload the Olist source files to `Files/landing/initial/` (and incremental/unseen files to their respective subfolders) and place `config/metadata_config.json` in `Files/metadata/`.
4. Run `NB_00` → `NB_01`, then trigger **`PL_MDEA_MASTER`** to execute `Register_Batch → Run_Pipeline → Mark_Complete`.
5. Run `NB_04_FRAMEWORK_TESTS` to persist test results, `NB_07` for AI onboarding / HTML profiling, and `NB_08` to query audit tables via `ask_audit()`.

---

## Roadmap

* Live deployment and end-to-end validation of `AzureAdlsAdapter` on Azure ADLS Gen2.
* Direct Lake Power BI observability dashboard built on `audit_*` and `meta_*` tables.
* Automated failure alerting on reconciliation mismatches and `>= 5%` null drift.
