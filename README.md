# Olist E-commerce Lakehouse

A Databricks pipeline that turns raw e-commerce CSV files into clean, tested Delta tables and a Power BI dashboard.

**Stack:** PySpark, SQL, Delta Lake, Databricks (Unity Catalog, Jobs), Power BI

![Power BI dashboard](docs/dashboard.png)

## Results

| Measure | Value |
|---|---|
| Orders | 99,441 |
| Customers | 96,096 |
| Customer address versions | 96,355 |
| Revenue (items only) | R$ 13.49 million |
| Delivered late, where a delivery date exists | 6.8% |
| Top category | health_beauty, 9.3% of revenue |

São Paulo orders arrive in 8.7 days on average, against 21 or more in several northern states.

## How it works

```mermaid
flowchart LR
  A[9 CSV files] --> B[Bronze: raw Delta tables]
  B --> C[Silver: typed, deduplicated]
  B --> Q[Quarantine: rejected rows + reasons]
  C --> D[Quality checks]
  D --> G[Gold: star schema + dashboard tables]
  G --> P[Power BI dashboard]
```

The five pipeline steps run as one Databricks job, in under 4 minutes on the free edition:

![Databricks job run](docs/databricks_job.png)

## Run it

**Quick way:** put the 9 CSV files in `data/`, then:

```
pip install --upgrade databricks-sdk
python deploy.py https://YOUR-WORKSPACE.cloud.databricks.com
```

It asks you to log in, uploads everything, creates a job and runs it.

Then connect the dashboard (needs Power BI Desktop) and click **Refresh now**:

```
python connect_dashboard.py https://YOUR-WORKSPACE.cloud.databricks.com
```

**Pipeline by hand:**

1. Create a [Databricks Free Edition](https://www.databricks.com/learn/free-edition) account.
2. Download the [Olist dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle and unzip it.
3. In Databricks, create a folder in your workspace and import the files from `notebooks/`. Keep them in the same folder.
4. Open `00_config`. If your catalog isn't called `workspace`, change `CATALOG`.
5. Run `01_setup`.
6. In Catalog, open `olist_bronze` > `landing` and upload the 9 CSV files. Don't rename them.
7. Run `02_bronze`, `03_silver`, `04_quality_checks`, `05_gold` and `06_gold_checks`, in that order.

## Notebooks

| Notebook | What it does |
|---|---|
| `00_config` | Names, paths and expected columns |
| `01_setup` | Creates the schemas and the upload volume. Run once |
| `02_bronze` | Loads the CSV files unchanged. Stops if a file's columns differ |
| `03_silver` | Converts types, rejects bad rows, removes duplicates, merges |
| `04_quality_checks` | Tests the result and saves it to `quality_results` |
| `05_gold` | Builds the star schema and three dashboard tables |
| `06_gold_checks` | Proves that gold agrees with silver |

## Design decisions

- **Bronze keeps everything as text.** A bad date is rejected in silver with a reason, not silently lost at load.
- **Bad rows go to quarantine.** Each `<table>_quarantine` row lists every rule it broke in `_errors`.
- **Silver uses `MERGE`.** Running it twice creates no duplicates, and unchanged rows aren't rewritten.
- **Reviews use two key columns.** One review can cover several orders, so `review_id` alone isn't unique.
- **Customer history is real (SCD Type 2).** Olist records the address used for each order, so `dim_customer` keeps a new version whenever a person's address changes. Each order joins to the version valid at that time.
- **Unknown members use key `-1`.** Sales with a missing product or seller still count towards revenue.
- **Revenue has one definition:** item price without freight, excluding cancelled and unavailable orders.
- **FAIL and WARN are different.** FAIL means the pipeline is wrong and stops the job. WARN means the source data has a gap.

## Known limits

- The dataset is a fixed download, so there is no real daily feed.
- `MERGE` doesn't delete rows that disappear from the source.
- If a row that was once good later breaks a rule, its last good version stays in silver.

## Data

Brazilian E-Commerce Public Dataset by Olist, about 100,000 orders from 2016 to 2018.
Check the licence on the Kaggle page. Don't commit the CSV files to this repository.
