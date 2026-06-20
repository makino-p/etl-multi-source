# etl-multi-source

> ETL — Multi-Source Pipeline (API + CSV + JSON)

`ETL` `API Integration` `Pandas` `CSV` `JSON`

---

## Overview

Create a production-style ETL pipeline that combines 3 data sources.

Requirements:
- Source 1 (API): Fetch from https://jsonplaceholder.typicode.com
  * /users (10 records) — user profiles
  * /posts (100 records) — content

- Source 2 (CSV): Generate and save users_enriched.csv with 10 rows:
  Fields: user_id, department, country, annual_revenue_usd, contract_type, active

- Source 3 (JSON): Generate and save products.json with 50 products:
  Fields: product_id, name, category, price_usd, stock_qty, supplier_id (maps to user_id)

- TRANSFORM:
  * Join users (API) + users_enriched (CSV) on us

## Features

- Source 1 (API): Fetch from https://jsonplaceholder.typicode.com
- /users (10 records) — user profiles
- /posts (100 records) — content
- Source 2 (CSV): Generate and save users_enriched.csv with 10 rows:
- Source 3 (JSON): Generate and save products.json with 50 products:
- TRANSFORM:
- Join users (API) + users_enriched (CSV) on user_id → enriched_users
- Join posts (API) + enriched_users on userId → enriched_posts
- Join products (JSON) + enriched_users on supplier_id → enriched_products
- Clean all: strip strings, validate numeric, fix dates
- Calculate: revenue_per_post (annual_revenue / post_count), stock_value (price * qty)
- Flag high_value_supplier (annual_revenue > median)
- LOAD:
- master_posts.csv — posts with full user context
- master_products.csv — products with supplier info
- pipeline_summary.xlsx — 4 sheets: Overview, Users, Posts, Products
- Log each stage with timestamp, records in/out, elapsed time
- Print: pipeline summary table with all stage metrics

---

## Tech Stack

| Library | Purpose |
|---|---|
| `numpy` | Data processing |
| `pandas` | Data processing |
| `requests` | Data processing |

---

## Quick Start

```bash
git clone https://github.com/makino-p/etl-multi-source.git
cd etl-multi-source
pip install numpy pandas requests
python solution.py
```

## Dependencies

```bash
pip install numpy pandas requests
```

## Key Functions

- `fetch_api_data()`
- `generate_users_enriched_csv()`
- `generate_products_json()`
- `clean_data()`
- `main()`

## Output Files

| File | Description |
|---|---|
| `.git` | Generated output |
| `master_posts.csv` | Generated output |
| `master_products.csv` | Generated output |
| `pipeline_summary.xlsx` | Generated output |
| `products.json` | Generated output |
| `users_enriched.csv` | Generated output |

---

## Project Stats

- **Lines of code**: 215
- **Functions**: 5
- **Output files**: 6

---

## Skills Demonstrated

`ETL` `API Integration` `Pandas` `CSV` `JSON`

---

## License

MIT
