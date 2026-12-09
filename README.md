# Real-Time Medical Telemetry & Dynamic Claims Engine

A streaming **Medallion lakehouse** (Bronze → Silver → Gold) that follows one story from the first
overheating insulin pump to the insurer's loss reserve — built with **Python, PySpark Structured
Streaming, Spark SQL, Delta Lake, AWS Kinesis and S3** (emulated locally with LocalStack in Docker).

**Live dashboards:** https://sailohith22.github.io/medical-claims-pipeline/reports/index.html

![Device Quality dashboard](docs/images/quality.jpg)

---

## The story

Three companies share data:

| Company | Data | Arrives as |
|---|---|---|
| **MedPulse Devices** – insulin-pump maker | telemetry from 2,000 pumps (glucose, battery temperature, dose requested vs delivered, error codes) | a live **Kinesis** stream |
| **MedPulse factory** | 8 manufacturing lots and their battery suppliers | daily reference file |
| **HealthShield Insurance** | 2,000 member policies (with SSN, name, birth date) and claim files | daily reference file + claim batches |

One battery supplier ships a bad batch. Every pump in **LOT-1005** starts to overheat and under-dose
insulin. Patients go to the ER, claims arrive, and the insurer has to decide what to pay and how much
money to set aside. The pipeline answers, automatically:

1. **Which lot is failing, and why?** → LOT-1005, Northwind Cells batteries
2. **Which claims do we pay, deny or review?** → automated adjudication with Spark SQL + Delta MERGE
3. **How much should finance reserve?** → approved + pending + IBNR, minus manufacturer recovery

All data is simulated. Fake SSNs start with `9` — real SSNs never do, so the data can never match a real person.

---

## Architecture

```mermaid
flowchart LR
    P[2,000 insulin pumps<br/>simulator] -->|PutRecords<br/>partition key = device_id| K[Kinesis<br/>2 shards]
    K --> L[Lander<br/>checkpointed, idempotent]
    L --> S3[(S3 raw zone<br/>dt=/hour= partitions)]
    S3 -->|Structured Streaming| B[BRONZE<br/>raw Delta table]
    B -->|watermark 30 min<br/>dedupe event_id<br/>stream-static join<br/>remove PHI| S[SILVER<br/>telemetry + dimensions]
    R[Factory lots +<br/>insurance policies] -->|SHA-256 tokenization| S
    C[Claim files<br/>837-style batches] --> G2
    S --> G1[GOLD lot_health]
    G1 --> G2[GOLD claims<br/>Spark SQL adjudication<br/>Delta MERGE]
    G2 --> G3[GOLD loss_reserve<br/>IBNR + subrogation]
    G1 & G2 & G3 --> D[5 dashboards]
```

| Layer | Tables | What happens |
|---|---|---|
| **Landing** | `s3://medpulse-lake/raw/telemetry/` | Kinesis records written as JSON-lines files, partitioned by arrival date/hour |
| **Bronze** | `bronze/telemetry` | Raw readings exactly as received + `_ingested_at`, `_source_file`; corrupt lines kept in `_corrupt_record` |
| **Silver** | `silver/telemetry`, `dim_lot`, `dim_device`, `dim_policy` | Typed timestamps, 30-min watermark, de-duplication, joins to lot / supplier / policy, PHI removed |
| **Gold** | `lot_health`, `claims`, `loss_reserve` | Business answers for quality, claims and finance teams |

---

## Messy data on purpose

| Scenario | How it shows up | How the pipeline handles it |
|---|---|---|
| Late data | ~2% of readings upload 10–25 min late (pump offline) | Event-time **watermark** of 30 minutes keeps them |
| Duplicates | ~1% of readings sent twice (network retry) | `dropDuplicatesWithinWatermark(event_id)` |
| Defective lot | LOT-1005 heats ~1.5 °C/min and under-doses | Lot-level rule: ≥ 20% of *different* pumps overheating = DEFECTIVE |
| One-off glitches | Random hot reading on healthy pumps | Ignored — counted per lot, not per reading |
| PHI / PII | Names, SSNs, birth dates in raw feeds | Keyed SHA-256 token, names dropped, DOB → age band |
| Claim corrections & resends | Same claim re-sent, sometimes with a new amount | Delta **MERGE** on `claim_id` + `claim_version` |
| Lapsed policies | ~5% of members | Claims denied: `POLICY_NOT_ACTIVE` |

---

## Results (latest run)

**Pipeline**

| Metric | Value |
|---|---|
| Readings streamed through Kinesis → S3 → Bronze | **30,307** (counts reconciled at every hop) |
| Silver rows after de-duplication | **30,000** (307 duplicates removed) |
| Late readings kept by the watermark | **593**, up to **25 min** late |
| Readings missing a lot or policy after joins | **0** |
| PHI columns in Silver | **0** |

**Device quality**

| Lot | Battery supplier | Pumps overheated | Dose accuracy | Status |
|---|---|---|---|---|
| LOT-1005 | Northwind Cells | **250 / 250 (100%)** | **77.3%** | **DEFECTIVE** |
| all other lots | Apex Cells, Brightline Power | ≤ 1.2% | 98.5% | OK |

**Claims** (266 claims, two batches)

| Decision | Claims | Notes |
|---|---|---|
| Auto-approved | 230 | **$676,580** to pay, all of it defect-related |
| Denied – policy not active | 25 | lapsed policies |
| Pending review | 11 | 7 over $20K, 4 pump replacements with no known defect |
| MERGE | 26 inserted, **30 corrections applied, 20 resends ignored** | re-running a batch changes nothing (idempotent) |

**Loss reserve**

| Component | USD |
|---|---|
| Approved claims (case reserve) | 676,580 |
| Pending review × 70% expected approval | 186,700 |
| IBNR – 84 affected members not yet claimed | 246,029 |
| **Total reserve** | **1,109,309** |
| Expected recovery from manufacturer (80%, subrogation) | 879,831 |
| **Net exposure** | **229,478** |

---

## Dashboards

Five pages, one per audience, all reading the same Gold tables. Click a name to open the live page.

| Page | Audience | Shows |
|---|---|---|
| [Overview](https://sailohith22.github.io/medical-claims-pipeline/reports/index.html) | everyone | headline KPIs, pipeline flow, links |
| [Device Quality](https://sailohith22.github.io/medical-claims-pipeline/reports/quality.html) | manufacturer quality team | overheat share by lot, temperature and dose curves, root cause by supplier |
| [Claims](https://sailohith22.github.io/medical-claims-pipeline/reports/claims.html) | insurer claims team | decisions and reasons, claims by type, billed vs paid, defect-related dollars |
| [Finance](https://sailohith22.github.io/medical-claims-pipeline/reports/finance.html) | insurer finance | reserve waterfall, reserve by lot, recovery what-if, IBNR basis |
| [Pipeline Health](https://sailohith22.github.io/medical-claims-pipeline/reports/pipeline.html) | data engineering | records per layer, ingestion volume, late-upload histogram, Delta versions |

### Overview
![Overview dashboard](docs/images/overview.jpg)

### Device Quality
![Device Quality dashboard](docs/images/quality.jpg)

### Claims
![Claims dashboard](docs/images/claims.jpg)

### Finance
![Finance dashboard](docs/images/finance.jpg)

### Pipeline Health
![Pipeline Health dashboard](docs/images/pipeline.jpg)

---

## Testing

- **19 unit tests** (`pytest`) on small hand-made DataFrames: simulator scenarios, de-duplication,
  PHI removal, token determinism and key dependence, every adjudication rule, payout math,
  **MERGE idempotency on real Delta Lake**, and the IBNR formula.
- **16 data quality checks** on the real lake after every run (`spark_jobs/data_quality.py`):
  uniqueness, no PHI, join coverage, value ranges, `approved ≤ billed`, reserve totals reconcile.
  The script exits non-zero on any failure so a scheduler can stop the pipeline.

---

## Run it yourself

Requirements: Docker Desktop (8 GB RAM is enough).

```bash
git clone https://github.com/SaiLohith22/medical-claims-pipeline.git
cd medical-claims-pipeline
docker compose up -d --build

# reference data (lots, pumps, policies)
docker compose exec spark python simulator/reference_data.py

# streaming lake: AWS setup -> 15-min backfill -> Kinesis -> S3 -> Bronze -> Silver
docker compose exec spark python ops/rebuild.py

# Gold layer
docker compose exec spark python spark_jobs/gold_lot_health.py
docker compose exec spark python simulator/claims.py --batch 1
docker compose exec spark python spark_jobs/gold_claims.py --batch 1
docker compose exec spark python simulator/claims.py --batch 2
docker compose exec spark python spark_jobs/gold_claims.py --batch 2
docker compose exec spark python spark_jobs/gold_loss_reserve.py

# prove it
docker compose exec spark python -m pytest tests -v
docker compose exec spark python spark_jobs/data_quality.py
docker compose exec spark python spark_jobs/build_dashboards.py   # -> reports/index.html
```

Live mode instead of backfill: `python simulator/producer.py --minutes 10 --interval 10`
and `python spark_jobs/bronze_telemetry.py --continuous`.

---

## Project structure

```
simulator/        reference data, pump telemetry, Kinesis producer, claim files, AWS setup
ingestion/        Kinesis -> S3 lander (checkpointed, Firehose-style)
spark_jobs/       common.py (Spark + Delta + S3), transforms.py (testable business rules),
                  bronze / silver / gold jobs, data_quality.py, build_dashboards.py
ops/              rebuild.py (one-command rebuild), reset_silver.py
tests/            pytest unit tests
reports/          generated dashboards (GitHub Pages)
docker/           Spark image (Python 3.11, Java 17, PySpark 3.5.3, Delta 3.2.1)
docker-compose.yml
```

---

## Design decisions

- **Kinesis → S3 lander instead of a direct Spark–Kinesis source.** Open-source Spark has no built-in
  Kinesis source; the common AWS pattern is Kinesis → Firehose → S3 → Spark. The lander checkpoints the
  last sequence number per shard *after* the S3 write (at-least-once) and names files by first sequence
  number, so a replay overwrites instead of duplicating.
- **Partition key = `device_id`.** Each pump's readings stay in order within a shard.
- **30-minute watermark.** Pumps can be offline ~25 minutes; the watermark bounds the de-duplication
  state Spark keeps. Readings later than that would be dropped — a business trade-off, not just a setting.
- **Keyed SHA-256 (secret pepper), not plain SHA-256.** There are only ~1 billion possible SSNs, so a
  plain hash can be reversed by brute force. The key lives outside the data (environment variable here;
  AWS Secrets Manager in production).
- **Broadcast stream-static join.** Reference tables are small, so they are broadcast and the stream is
  never shuffled. Delta re-reads them each micro-batch, so reference updates flow in automatically.
- **MERGE with a pre-filter.** Rows that would not change anything are removed before the MERGE, so a
  pure resend batch writes no files and creates no new table version. A `row_number` window keeps one
  version per claim inside each batch (MERGE fails if two source rows match one target row).
- **Business rules separated from I/O** (`transforms.py`, SQL constants) so they can be unit tested
  without S3, Kinesis or streaming.
- **Assumptions stored with the numbers.** `assumed_review_approval_rate` and `assumed_recovery_rate`
  are columns in `loss_reserve`, and every run is a Delta version finance can time-travel to.
- **Pinned versions everywhere** (Spark, Delta, hadoop-aws, LocalStack 4.12) so the project builds the
  same way next year.

---

## Limitations and next steps

- LocalStack's free version keeps data in memory; after a restart run `ops/rebuild.py` (~5 minutes).
  Switching to real AWS only needs `AWS_ENDPOINT_URL` removed and real credentials.
- Orchestrate the jobs with Airflow or AWS Step Functions instead of manual commands.
- Register tables in AWS Glue / Unity Catalog; add row-level access control on Bronze (raw PHI).
- Replace the simple frequency × severity IBNR with development triangles (chain-ladder).
- Slowly changing dimensions (SCD Type 2) for policy changes over time.

---

**Author:** SaiLohith Dodda · [GitHub](https://github.com/SaiLohith22)
