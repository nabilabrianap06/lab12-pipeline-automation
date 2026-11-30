# Lab 12 - Retail Data Pipeline Automation

This pipeline turns retail sales CSV files into tables for analysis. Python loads the files into the `raw` schema in DuckDB. dbt cleans the data in `staging` and builds the tables in `dw`. Airflow runs these steps in order, checks the data, and exports monthly revenue.

## Run the project

Open the repository in VS Code with Docker Desktop and the Dev Containers extension, then select **Reopen in Container**. GitHub Codespaces can also use the [same configuration](.devcontainer/devcontainer.json). When setup finishes, open a new terminal and run these commands from the repository root.

```bash
make help
make el
make tables
make transform test
make tables
make run-dag
```

`make tables` first shows the raw tables. After the transform, it also shows the staging views and analytics tables. `make run-dag` runs the DAG once from the terminal. To view the graph, logs, and XCom in the browser, run `make airflow`, open port `8080`, then enable and trigger `retail_pipeline`.

If the DAG does not appear, run `airflow dags list-import-errors`. If DuckDB reports a lock, close other processes that have the database open before retrying.

The verified setup used Python 3.12, Airflow 3.4.0, dbt Core 1.12.7, dbt-duckdb 1.11.1, and DuckDB 2.0.0.

## Data cleaning

| Practice 10 step | SQL in Lab 12 |
| --- | --- |
| `to_datetime(errors="coerce")` | `TRY_CAST(... AS DATE)` returns `NULL` for an invalid date. |
| `fillna(0)` | `COALESCE(TRY_CAST(... AS INTEGER), 0)` sets missing or invalid quantities to zero. |
| `drop_duplicates` | `ROW_NUMBER()` keeps one row per `order_id`. |
| Filter negative quantities | `WHERE quantity >= 0` removes rows with negative quantities. |

The starting file has 244 sales rows. The [staging model](dbt/models/staging/stg_sales.sql) keeps 242 after removing one duplicate row for order 1011 and order 1241, which has a quantity of -1. The date for order 1242 becomes `NULL` and triggers `not_null_stg_sales_order_date`. The test uses `severity: warn`, so the run continues. The [fact model](dbt/models/marts/fact_sales.sql) uses `ref('stg_sales')` to tell dbt to build staging first. It filters out the invalid date, leaving 241 rows.

```bash
make sql Q="SELECT count(*) FROM raw.sales"
make sql Q="SELECT count(*) FROM staging.stg_sales"
make sql Q="SELECT count(*) FROM dw.fact_sales"
```

## Airflow workflow

```text
check_source_files -> extract_load -> dbt_run -> dbt_test
  -> report -> export_monthly_revenue
```

The [DAG](dags/retail_pipeline.py) is scheduled daily in the Jakarta time zone. Most tasks can retry once after 20 seconds. The `dbt_test` task has zero retries. On the first run, XCom from `extract_load` recorded 20 customers, 10 products, and 244 sales rows.

## Test results

| Scenario | Raw rows | Fact rows | Result |
| --- | ---: | ---: | --- |
| Starting data | 244 | 241 | All six tasks succeeded. The export covered January through June 2024. |
| July file added | 289 | 286 | The pipeline loaded 45 new transactions. July revenue was 81,300,000. |
| Unknown customer 999 added | 291 | 288 | The customer relationship test failed and blocked reporting and export. |
| After `make fix` | 289 | 286 | All six tasks succeeded. The fact table had zero rows for customer 999. |

To repeat the scenarios from the starting data, run these commands one at a time. The run after `make break` should fail on the customer relationship test. Continue with `make fix` to check recovery.

```bash
make new-day
make run-dag
make break
make run-dag
make fix
make run-dag
```

## Part E models and export

- [Monthly sales by region](dbt/models/marts/mart_sales_region_month.sql) joins the sales fact table with the customer and date dimensions.
- [Top five products by category](dbt/models/marts/mart_top5_products_per_category.sql) uses `ROW_NUMBER()` to rank products by revenue within each category.
- [Monthly revenue growth](dbt/models/marts/mart_revenue_growth.sql) uses `LAG()` to compare revenue with the previous month.
- [Customer spending rank](dbt/models/marts/mart_top_customers.sql) ranks customers by total spending.

The [product category test](dbt/models/marts/schema.yml) accepts `Accessories`, `Electronics`, and `Furniture`. After recovery, dbt built 12 models. Eighteen of the 19 tests passed, with one warning for the invalid date. The `export_monthly_revenue` task wrote 62 rows to `data/export/monthly_revenue.csv`. The rows matched DuckDB.

## Finding and proposed change

Order 1289 for customer 999 was already in the fact table when the test failed because `dbt_run` ran first. The CSV had the same hash after the failure and after recovery.

One way to protect the fact table is to check customer relationships in staging and require the check to pass before building the fact model. Models and tests can run in dependency order with [dbt build](https://docs.getdbt.com/reference/commands/build).
