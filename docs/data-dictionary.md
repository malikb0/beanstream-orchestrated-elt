# BeanStream Orchestrated ELT — Data Dictionary

BeanStream Orchestrated ELT (P04) schedules and observes the tested BeanStream marts as they move from P02 PostgreSQL 16 to a P03-style BigQuery Sandbox copy, with a hard parity gate before any notification.

## 🧭 At a glance

| Item | Value |
|---|---|
| Source | `warehouse.marts` in P02 PostgreSQL 16, read through the running P02 container `beanstream-dbt-postgres-1` via `docker exec`; `localhost:5434` is only the externally published port |
| Destination | BigQuery Sandbox dataset `beanstream_marts`, location `US` |
| Tables | 5 marts |
| Rows | 688 (40 + 12 + 4 + 362 + 270) |
| Data | Synthetic, 2024, seed 42 |
| Orchestrator | Local Dagster instance in this repository |
| Build state | Build complete and published. The counts and KPIs below are targets inherited from P02/P03, reproduced through P04's own gate (see the [parity report](parity-report.md)): cloud counts in [docs/load-log.md](load-log.md), the six-KPI parity result in [docs/parity-report.md](parity-report.md). |

The counts and KPIs on this page are verified in the predecessor projects. P04 has since reproduced them through its own assets: the parity gate passed 6/6 KPIs and 5/5 counts on 2026-12-11 ([docs/parity-report.md](parity-report.md)), and the cloud counts are recorded in [docs/load-log.md](load-log.md).

## 🧠 Why these marts matter to the pipeline

The export and load are not a copy exercise. Each table carries a different slice of the same story, and a run is only trustworthy when all five slices arrive together.

| Mart | Job in one run | What a reader loses without it |
|---|---|---|
| `dim_customer` | Tells you **who bought**: one row per customer, with cleaned name, email, city, country, and signup date. | Revenue and orders lose their buyer context, and the 39 customers with orders cannot be explained against the 40-row roster. |
| `dim_product` | Tells you **what was sold**: one row per product, with category and the current catalog price. | Product-level revenue cannot be rolled up, and the difference between catalog price and line price disappears. |
| `dim_channel` | Tells you **where the order came from**, with deterministic IDs so app, partner, retail, and web always map to the same key. | Channel mix and every channel cut become unstable or unreadable across runs. |
| `dim_date` | Tells you **when it happened**: one row per day in the 2024 spine, with calendar parts ready for grouping. | Trend, month, quarter, and weekend analysis have no reliable calendar to join to. |
| `fct_sales` | Carries **the event itself**: one row per order line, with keys, status, quantity, charged price, and line amount. | There is no fact to count, sum, or reconcile, so every KPI disappears. |

The parity gate checks **both counts and KPIs on purpose**. Counts prove that every row made the trip — no loss, no duplication. KPIs prove the rows still mean the same thing after the trip — no re-typing, no re-rounding, no accidental filtering. A run with matching counts but wrong revenue is still broken, and correct KPIs over a truncated table are a coincidence, not evidence.

## 🧱 Tables and columns

Every column is `NOT NULL` in P02, and every primary key is unique. Types below are the BigQuery load types used for `beanstream_marts`. Rules marked FK are enforced by P02 relationship tests and re-checked by the P04 parity gate.

### `dim_customer`

**Grain:** one customer · **Key:** `customer_id` · **Rows:** 40.

| Column | BigQuery type | Rule |
|---|---|---|
| `customer_id` | `INT64` | NOT NULL; primary key; unique |
| `full_name` | `STRING` | NOT NULL; customer display name |
| `email` | `STRING` | NOT NULL; cleaned synthetic email |
| `city` | `STRING` | NOT NULL; customer city |
| `country` | `STRING` | NOT NULL; customer country |
| `signup_date` | `DATE` | NOT NULL; date the customer signed up |

### `dim_product`

**Grain:** one product · **Key:** `product_id` · **Rows:** 12.

| Column | BigQuery type | Rule |
|---|---|---|
| `product_id` | `INT64` | NOT NULL; primary key; unique |
| `product_name` | `STRING` | NOT NULL; product name |
| `category` | `STRING` | NOT NULL; product category |
| `unit_price` | `NUMERIC` | NOT NULL; current catalog price, not the historical line price |

### `dim_channel`

**Grain:** one channel · **Key:** `channel_id` · **Rows:** 4.

| Column | BigQuery type | Rule |
|---|---|---|
| `channel_id` | `INT64` | NOT NULL; primary key; unique; deterministic ID (1=app, 2=partner, 3=retail, 4=web) |
| `channel` | `STRING` | NOT NULL; channel name |

Channel IDs are assigned alphabetically: `1` = app, `2` = partner, `3` = retail, `4` = web.

### `dim_date`

**Grain:** one day · **Key:** `date_id` · **Rows:** 362 (2024-01-01 → 2024-12-27).

| Column | BigQuery type | Rule |
|---|---|---|
| `date_id` | `INT64` | NOT NULL; primary key; unique; `YYYYMMDD` integer |
| `full_date` | `DATE` | NOT NULL; calendar date |
| `year` | `INT64` | NOT NULL; calendar year (2024) |
| `quarter` | `INT64` | NOT NULL; 1–4 |
| `month` | `INT64` | NOT NULL; 1–12 |
| `month_name` | `STRING` | NOT NULL; month name from P02 |
| `day` | `INT64` | NOT NULL; day of month |
| `day_of_week` | `INT64` | NOT NULL; ISO weekday, Monday=1 … Sunday=7 |
| `day_name` | `STRING` | NOT NULL; day name from P02 |
| `is_weekend` | `BOOL` | NOT NULL; true when ISO day is 6 or 7 |
| `month_start` | `DATE` | NOT NULL; first day of the month |

### `fct_sales`

**Grain:** one order line · **Key:** `order_item_id` · **Rows:** 270.

| Column | BigQuery type | Rule |
|---|---|---|
| `order_item_id` | `INT64` | NOT NULL; primary key; unique; fact grain |
| `order_id` | `INT64` | NOT NULL; order header ID; degenerate dimension, not joined |
| `date_id` | `INT64` | NOT NULL; FK → `dim_date.date_id` |
| `customer_id` | `INT64` | NOT NULL; FK → `dim_customer.customer_id` |
| `product_id` | `INT64` | NOT NULL; FK → `dim_product.product_id` |
| `channel_id` | `INT64` | NOT NULL; FK → `dim_channel.channel_id` |
| `order_status` | `STRING` | NOT NULL; `completed`, `shipped`, `pending`, or `cancelled` |
| `quantity` | `INT64` | NOT NULL; units on the line |
| `unit_price` | `NUMERIC` | NOT NULL; price charged on the line, 2 dp |
| `line_amount` | `NUMERIC` | NOT NULL; `ROUND(quantity * unit_price, 2)` |

## 🔗 Relationships

```mermaid
erDiagram
    dim_customer ||--o{ fct_sales : "customer_id"
    dim_product  ||--o{ fct_sales : "product_id"
    dim_channel  ||--o{ fct_sales : "channel_id"
    dim_date     ||--o{ fct_sales : "date_id"

    dim_customer {
        INT64 customer_id PK
        STRING full_name
        STRING email
        STRING city
        STRING country
        DATE signup_date
    }

    dim_product {
        INT64 product_id PK
        STRING product_name
        STRING category
        NUMERIC unit_price
    }

    dim_channel {
        INT64 channel_id PK
        STRING channel
    }

    dim_date {
        INT64 date_id PK
        DATE full_date
        INT64 year
        INT64 quarter
        INT64 month
        STRING month_name
        INT64 day
        INT64 day_of_week
        STRING day_name
        BOOL is_weekend
        DATE month_start
    }

    fct_sales {
        INT64 order_item_id PK
        INT64 order_id
        INT64 date_id FK
        INT64 customer_id FK
        INT64 product_id FK
        INT64 channel_id FK
        STRING order_status
        INT64 quantity
        NUMERIC unit_price
        NUMERIC line_amount
    }
```

*Caption: the four dimensions sit on the one side and `fct_sales` on the many side; every fact line points to exactly one row in each dimension, while a dimension row may have zero or many fact lines.*

| Notation | Cardinality | How to read it here |
|---|---|---|
| `\|\|--o{` | one-to-zero-or-many | One dimension row relates to zero or many `fct_sales` lines |
| `}o--\|\|` | zero-or-many-to-one | Many `fct_sales` lines relate to one dimension row |

| Fact column | Dimension table | Dimension key |
|---|---|---|
| `customer_id` | `dim_customer` | `customer_id` |
| `product_id` | `dim_product` | `product_id` |
| `channel_id` | `dim_channel` | `channel_id` |
| `date_id` | `dim_date` | `date_id` |

`order_id` is a **degenerate dimension**: it labels the order header inside `fct_sales` but is not joined to a separate dimension table.

## 🎬 How one row travels through P04

Take one concrete line, `order_item_id = 1` (the first row in the sample below): a shipped line on order 1, 23 December 2024, customer 11, product 3, channel 1, quantity 1 at 18.75, so `line_amount = 18.75`.

| Step | Asset | What happens to the row | Where it can go wrong |
|---|---|---|---|
| 1 | `dbt_build` | P02 rebuilds `marts.fct_sales`; P04 reads the tested local row instead of recreating it. | P02 is stale or fails, so P04 orchestrates the wrong baseline. |
| 2 | `export_marts` | The row is written to `data/export/fct_sales.csv` in primary-key order, with ISO dates, lowercase `true`/`false`, and exactly two decimal places; its row count and SHA-256 go into `manifest.json`. | A dropped row changes the count and hash; a duplicated row breaks the 270 target; a re-typed money value (float, one decimal, or a currency symbol) silently changes the KPI. |
| 3 | `bq_load` | The row is loaded into `<BQ_PROJECT>.beanstream_marts.fct_sales` with the explicit schema, so `unit_price` and `line_amount` land as `NUMERIC`, not strings. | A wrong schema or a skipped header turns money into text or shifts a column. |
| 4 | `parity_gate` | The parity SQL reads the row back from BigQuery and aggregates it into revenue, orders, units, AOV, cancellation rate, and customers with orders; the gate compares those against 7261.50 / 99 / 448 / 73.35 / 0.1750 / 39, plus counts and key checks. | A duplicated row inflates revenue and units; a dropped row lowers them; a re-typed value changes the sum without changing the count. Any mismatch must fail the run. |
| 5 | `notify` | Only after the gate passes does the notifier write the local dry-run record with the run ID, status, and parity summary. | Running it early or after a failure announces a success the data does not support. |

Three failure shapes, three different symptoms:

- **Dropped row:** the count check catches the missing line, and revenue and units fall by that line's amount; the run must fail rather than publish a smaller "truth".
- **Duplicated row:** the count check catches 271 instead of 270, the duplicate-PK checks catch a repeated `order_item_id`, and revenue and units double-count the line if the key check is skipped.
- **Re-typed row:** counts can still match, so only the KPI and schema checks catch a string price, a rounded value, or a date stored as text; that is why the gate does not stop at row counts.

The row becomes evidence only when all five steps agree on the same numbers.

## 🧾 Sample rows

Five actual `fct_sales` lines from P02:

```csv
order_item_id,order_id,date_id,customer_id,product_id,channel_id,order_status,quantity,unit_price,line_amount
1,1,20241223,11,3,1,shipped,1,18.75,18.75
2,1,20241223,11,6,1,shipped,1,9.50,9.50
3,2,20240713,6,10,1,completed,2,22.00,44.00
4,2,20240713,6,1,1,completed,3,12.50,37.50
5,2,20240713,6,8,1,completed,3,8.25,24.75
```

*Caption: one row per order line; channel `1` is app, and `line_amount` is `quantity × unit_price` rounded to 2 dp.*

| `channel_id` | `channel` |
|---:|---|
| 1 | app |
| 2 | partner |
| 3 | retail |
| 4 | web |

*Caption: the real four-row channel lookup, matching the deterministic IDs in `dim_channel`.*

Customer, product, and date rows are intentionally not reproduced here.

## 📏 Rules and KPI formulas

- `line_amount = ROUND(quantity * unit_price, 2)`; money is stored as a plain decimal with 2 dp. **Why:** the fact must reproduce the amount that was charged, and rounding once at the line keeps revenue auditable instead of recomputing it differently in every query.
- Cancelled lines stay in `fct_sales`; they are filtered downstream, never deleted. **Why:** a cancellation is a real event; keeping it preserves the full order history and feeds the cancellation-rate KPI, while the filter keeps it out of realised sales.
- KPI filter: `order_status <> 'cancelled'`. **Why:** revenue, orders, units, AOV, and customers with orders describe realised sales; only the cancellation rate deliberately looks at all rows.
- Money is `NUMERIC`, not `FLOAT`. **Why:** binary floating point cannot represent every 2-dp amount exactly, so a float would drift the totals and break parity.
- Facts join dates through `date_id` (`YYYYMMDD`), not a date string. **Why:** the integer key is stable across Postgres and BigQuery, while a text date invites format and timezone mistakes.
- Channel IDs are deterministic (`1=app, 2=partner, 3=retail, 4=web`). **Why:** a stable key keeps the channel mix and every channel join identical between the local marts and the cloud copy, run after run.

| KPI | Formula | Target (P02/P03) |
|---|---|---:|
| Revenue | `SUM(line_amount)` with the KPI filter | 7261.50 |
| Orders | `COUNT(DISTINCT order_id)` with the KPI filter | 99 |
| Units | `SUM(quantity)` with the KPI filter | 448 |
| Average order value (AOV) | revenue ÷ orders = 7261.50 ÷ 99 | 73.35 |
| Cancellation rate | cancelled orders ÷ all orders = 21 ÷ 120 | 0.1750 (17.5%) |
| Customers with orders | `COUNT(DISTINCT customer_id)` from `fct_sales` with the KPI filter | 39 |

Status mix across the 120 order headers: completed 51 · shipped 29 · cancelled 21 · pending 19.

Channel mix across the 120 order headers: app 54 · web 39 · partner 16 · retail 11.

These values are verified in P02 and P03. P04 treats them as the parity target and has since reproduced all six through its own gate on 2026-12-11: [docs/parity-report.md](parity-report.md).

## ⚠️ Quirks and traps

| Trap | What to do |
|---|---|
| Postgres CSV booleans export as `t`/`f` | Convert to lowercase `true`/`false`; BigQuery may reject `t`/`f` |
| Dates are ISO | Export `DATE` values as `YYYY-MM-DD` |
| `date_id` is `YYYYMMDD` | Keep it as an integer key; do not treat it as an ISO date string |
| `dim_date` is a 362-day spine | It covers 2024-01-01 → 2024-12-27; absent days are not an error |
| One customer has no orders | `dim_customer` has 40 rows; `fct_sales` has 39 distinct customers |
| `NUMERIC` precision is 10,2 | Preserve 2 dp and avoid floating-point arithmetic for money |
| `order_id` repeats | It is not unique; use `order_item_id` for the fact grain |
| BigQuery Sandbox tables expire after 60 days | Re-run the load when the dataset expires; verify the current limit in the live docs |
| The parity baseline is not the P04 result | Compare the cloud tables to the inherited target; do not edit the target to make a run pass |
| A retry can hide a data failure | Retry only transient command errors; parity mismatch must fail the run |
| A green `dbt build` is not a green P04 run | The export, load, and parity assets are separate gates |

## 🔁 Local-to-cloud type map

| P02 PostgreSQL type | BigQuery type | Notes |
|---|---|---|
| `integer` | `INT64` | IDs, quantities, `date_id`, calendar parts |
| `numeric(10,2)` | `NUMERIC` | `unit_price`, `line_amount`; keep 2 dp |
| `text` | `STRING` | Names, email, city, country, category, status, channel |
| `date` | `DATE` | `signup_date`, `full_date`, `month_start` |
| `boolean` | `BOOL` | `is_weekend`; export as `true`/`false` |

## ✅ Verification

Run the source health check:

```bash
cd ~/projects/beanstream-orchestrated-elt
make check
```

Expected when P02 is up: the marts line reads `40/12/4/362/270 (688 total)`. A `WARN` on Dagster, P02 dbt, or `bq` means that tool is missing locally, not that the build is unverified.

Count the P02 marts directly:

```bash
./scripts/p02_psql.sh -c "
SELECT table_name, row_count FROM (
  SELECT 1 AS ord, 'dim_customer' AS table_name, COUNT(*) AS row_count FROM marts.dim_customer
  UNION ALL SELECT 2, 'dim_product', COUNT(*) FROM marts.dim_product
  UNION ALL SELECT 3, 'dim_channel', COUNT(*) FROM marts.dim_channel
  UNION ALL SELECT 4, 'dim_date', COUNT(*) FROM marts.dim_date
  UNION ALL SELECT 5, 'fct_sales', COUNT(*) FROM marts.fct_sales
) c ORDER BY ord;"
```

Expected: `dim_customer` 40 · `dim_product` 12 · `dim_channel` 4 · `dim_date` 362 · `fct_sales` 270.

The cloud count and the six KPIs are verified: [docs/load-log.md](load-log.md) records the BigQuery counts and [docs/parity-report.md](parity-report.md) records the six-KPI parity result. The source build is verified too: P02's `dbt build` records **95/95** checks with `ERROR=0` inside Dagster, and the full five-asset chain succeeded end-to-end (run `07968490`; see [STATUS.md](../STATUS.md)).
