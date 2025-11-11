# Ecommerce Seller Recommendation Data Pipeline

## Overview
This project implements an end-to-end data pipeline to generate **Top Seller Item Recommendations** for an e-commerce business.  
The pipeline follows a **Medallion Architecture (Bronze → Silver → Gold)** using:

- **Apache Spark**
- **HUDI** for incremental data storage
- **YAML-based config-driven ETL scripts**
- **Quarantine zone for invalid / rejected records**
- **Containerized execution environment** (via Docker or Jupyter-on-Spark)

The final output:  
A **recommendation dataset** listing the top-performing items per seller, combining internal & competitor sales trends.

---

## Project Structure

```
ecommerce_seller_recommendation/
├── configs/                    # Config-driven paths and parameters
│   └── ecomm_prod.yml
│
├── raw_data/                   # Bronze Layer (Raw Data)
│   ├── company_sales.csv
│   ├── competitor_sales.csv
│   └── seller_catalog.csv
│
├── silver/                     # Silver Layer (Cleaned + Standardized via Hudi)
│   ├── company_sales_hudi/
│   ├── competitor_sales_hudi/
│   └── seller_catalog_hudi/
│
├── quarantine/                 # Records that failed validation
│   ├── company_sales/
│   ├── competitor_sales/
│   └── seller_catalog/
│
├── gold/                       # Gold Layer (Business Output)
│   └── recommendations_csv/
│       └── part-00000-....csv  # Final Recommendation Output
│
├── src/                        # ETL + Recommendation Scripts
│   ├── etl_company_sales.py
│   ├── etl_competitor_sales.py
│   ├── etl_seller_catalog.py
│   └── consumption_recommendation.py
│
└── scripts/
    └── run_recommendation.sh   # Shell script to run recommendation pipeline
```

---

## Pipeline Flow

### 1. **Bronze Layer** - Raw Input
Raw CSV files are placed inside:

```
raw_data/
```

No transformations occur here. This acts as **source-of-truth** storage.

---

### 2. **Silver Layer** - Cleaned & Standardized Hudi Tables
Each dataset undergoes:

| Processing Step | Description |
|-----------------|-------------|
| Schema Validation | Ensure required columns exist |
| Null / Type Handling | Convert incorrect formats |
| Deduplication | Remove duplicate rows |
| Write to Hudi | Stored in `silver/*_hudi/` |
| Bad Rows → Quarantine | Sent to `/quarantine/<dataset>/` |

**Scripts used:**
- `src/etl_company_sales.py`
- `src/etl_competitor_sales.py`
- `src/etl_seller_catalog.py`

---

### 3. **Gold Layer** - Recommendation Engine
The final dataset combines:

- Seller Catalog (what they sell)
- Company Sales (how they perform internally)
- Competitor Sales (market demand)

**Top-selling item recommendations are generated per seller.**

**Script:** `src/consumption_recommendation.py`

**Output saved to:** `gold/recommendations_csv/`

---

## How to Run the Full Pipeline

### Option A — Run Step-by-Step
```bash
spark-submit src/etl_company_sales.py
spark-submit src/etl_competitor_sales.py
spark-submit src/etl_seller_catalog.py
spark-submit src/consumption_recommendation.py
```

### Option B — Run Only Recommendation Step
```bash
./scripts/run_recommendation.sh
```

---

## Configuration

All environment paths are stored in:

```
configs/ecomm_prod.yml
```

This allows easy migration to AWS, Databricks, EMR, or GCP.

---

## Deliverables Output

✔ Clean normalized data (Silver Hudi Tables)  
✔ Quarantine logging for invalid records  
✔ CSV output of recommendation results  
✔ Ready for AWS EMR + S3 deployment

---

## Next Steps (Optional: for cloud deployment)

| Task | Status |
|------|--------|
| Local ETL + Recommendation Pipeline | ✅ Completed |
| Convert Silver/Gold storage to S3 paths | 🔜 |
| Schedule pipeline with Airflow/Glue | 🔜 |
| Run recommendation job on EMR | 🔜 |
