
# 🚚 Supply Chain Lakehouse

### End-to-End Data Engineering Pipeline using Databricks, PySpark & Delta Lake

## 📌 Overview

**Supply Chain Lakehouse** is an end-to-end Data Engineering project built on **Databricks** using **PySpark, SQL, and Delta Lake**.

The project transforms raw supply-chain data into a structured, analytics-ready **Gold table** using the **Medallion Architecture**. It also demonstrates incremental data processing, data quality validation, Delta Lake features, optimization, and automated workflow orchestration.

---

## 🏗️ Architecture

```text
                    ┌──────────────────┐
                    │   CSV DATA       │
                    │     SOURCE       │
                    └────────┬─────────┘
                             │
                             ▼
                    ┌──────────────────┐
                    │     BRONZE       │
                    │  Raw Delta Data  │
                    └────────┬─────────┘
                             │
                             ▼
                    ┌──────────────────┐
                    │     SILVER       │
                    │ Clean & Transform│
                    └────────┬─────────┘
                             │
                             ▼
                    ┌──────────────────┐
                    │      GOLD        │
                    │ Business-Ready   │
                    │     Dataset      │
                    └────────┬─────────┘
                             │
              ┌──────────────┼──────────────┐
              │              │              │
              ▼              ▼              ▼
        Incremental     Data Quality    Delta Lake
          MERGE           Checks         Features
                                             │
                              ┌──────────────┼─────────────┐
                              ▼              ▼             ▼
                         Time Travel   Schema Evolution  OPTIMIZE
                                                           │
                                                           ▼
                                                       Z-ORDER
                             │
                             ▼
                    ┌──────────────────┐
                    │   DATABRICKS     │
                    │     WORKFLOW     │
                    └──────────────────┘
```

---

## 🛠️ Technology Stack

| Technology               | Purpose                                   |
| ------------------------ | ----------------------------------------- |
| **Databricks**           | Data Engineering platform                 |
| **PySpark**              | Data ingestion and transformation         |
| **SQL**                  | Data manipulation and Delta operations    |
| **Delta Lake**           | Reliable storage and ACID transactions    |
| **Databricks Workflows** | Pipeline orchestration                    |
| **GitHub**               | Version control and project documentation |

---

# 🥉 Bronze Layer

The Bronze layer is responsible for ingesting the raw CSV data into Delta Lake.

### Source

```text
/Volumes/workspace/default/supply_chain
```

### Bronze Table

```text
workspace.raw.bronze_supply_chain
```

### Operations performed

* Read CSV data using PySpark
* Enabled header and schema inference
* Stored raw data as a Delta table
* Inspected schema and record counts
* Checked for duplicate records
* Removed unnecessary customer-related columns
* Calculated initial shipping-delay information

The Bronze layer preserves the ingested data while preparing it for further processing.

---

# 🥈 Silver Layer

The Silver layer performs cleaning, standardization, and transformation.

### Silver Table

```text
workspace.raw.silver_supply_chain
```

### Transformations performed

### Data Cleaning

* Removed unnecessary columns
* Removed records with null `order_id`
* Checked column uniqueness
* Standardized column names

### Shipping Delay

Created:

```text
shipping_delay_days
```

using:

```text
Days for shipping (real)
-
Days for shipment (scheduled)
```

### Delivery Classification

Created `delivery_info` with:

```text
Early
On Time
Delayed
```

### Date Transformation

Converted order-date information into a proper date format and derived:

```text
order_year
order_month
order_quarter
```

The result is a clean and structured Silver dataset ready for business transformations.

---

# 🥇 Gold Layer

The project uses **one consolidated Gold table** containing the business-ready dataset.

### Gold Table

```text
workspace.raw.gold_supply_chain
```

Business calculations were created using PySpark.

### Total Sales

```text
order_item_quantity × order_item_product_price
```

### Discount Amount

```text
total_sales × order_item_discount
```

### Net Sales

```text
total_sales - discount_amount
```

### Profit Amount

```text
net_sales × order_item_profit_ratio
```

### Business Classifications

Created:

```text
order_value_category
```

with:

```text
Low
Medium
High
```

and:

```text
profit_category
```

with:

```text
Loss
Low Profit
High Profit
```

The Gold table represents the final analytics-ready dataset.

---

# 🔄 Incremental Data Processing

The project demonstrates incremental processing using **Delta MERGE**.

Instead of rebuilding the entire Gold table, new records are merged into the existing table.

```text
New Data
   │
   ▼
Delta MERGE
   │
   ├── Matching Order → UPDATE
   │
   └── New Order → INSERT
```

Implemented using:

```sql
MERGE INTO workspace.raw.gold_supply_chain
```

This demonstrates how the pipeline can handle new or changed records incrementally.

---

# ✅ Data Quality

Data quality validation is performed on the Gold layer.

Current checks include:

### Null Order IDs

```text
order_id IS NULL
```

### Negative Quantities

```text
order_item_quantity < 0
```

The validation produces:

```text
Data Quality: PASS
```

when the required conditions are satisfied.

This provides a basic validation layer before the processed data is consumed downstream.

---

# 🕒 Delta Lake Features

The project also demonstrates several advanced Delta Lake capabilities.

## Time Travel

Previous versions of the Gold table can be accessed using Delta Lake Time Travel.

Example:

```python
.option("versionAsOf", 0)
```

This allows historical versions of the dataset to be queried.

---

## 📜 Delta Table History

The history of the Gold table is inspected using:

```sql
DESCRIBE HISTORY workspace.raw.gold_supply_chain;
```

This provides information about operations performed on the Delta table.

---

## 🔄 Schema Evolution

Schema evolution was demonstrated using:

```python
.option("mergeSchema", "true")
```

This allows compatible schema changes to be incorporated into the Delta table.

---

## ⚡ OPTIMIZE

The Gold table is optimized using:

```sql
OPTIMIZE workspace.raw.gold_supply_chain
```

This improves the physical organization of Delta files.

---

## 🔎 Z-ORDER

Z-Ordering was applied on `order_id`:

```sql
OPTIMIZE workspace.raw.gold_supply_chain
ZORDER BY (order_id);
```

This improves data skipping for queries frequently filtering on the selected column.

---

# 🔄 Workflow Orchestration

The pipeline is automated using **Databricks Workflows**.

The workflow follows the dependency chain:

```text
Bronze
   ↓
Silver
   ↓
Gold
   ↓
Incremental MERGE
   ↓
Data Quality
```

Each task is configured with dependencies so that downstream tasks execute after the required upstream task completes successfully.

The workflow can also be scheduled for automated recurring execution.

---

# 📊 End-to-End Pipeline

```text
CSV Source
    │
    ▼
Bronze Delta
    │
    ▼
Silver Delta
    │
    ▼
Gold Delta
    │
    ├──────────────► Incremental MERGE
    │
    ├──────────────► Data Quality
    │
    └──────────────► Delta Features
                         │
                         ├── Time Travel
                         ├── Schema Evolution
                         ├── OPTIMIZE
                         └── Z-ORDER
    │
    ▼
Databricks Workflow
    │
    ▼
Analytics-Ready Supply Chain Data
```

---

# 📁 Repository Structure

```text
Supply-Chain-Lakehouse/
│
├── README.md
│
├── notebooks/
│   ├── 01_Bronze.py
│   ├── 02_Silver.py
│   ├── 03_Gold.py
│   ├── 04_Incremental_MERGE.py
│   ├── 05_Data_Quality.py
│   └── 06_Delta_Advanced.py
│
├── screenshots/
│   ├── bronze.png
│   ├── silver.png
│   ├── gold.png
│   ├── merge.png
│   ├── data_quality.png
│   ├── delta_history.png
│   └── workflow.png
│
└── docs/
    └── architecture.md
```

---

# 🎯 Key Data Engineering Concepts Demonstrated

* Medallion Architecture
* PySpark Data Transformation
* SQL
* Delta Lake
* Bronze / Silver / Gold layers
* Incremental Data Processing
* Delta MERGE
* Data Quality Validation
* Time Travel
* Schema Evolution
* Delta Table History
* OPTIMIZE
* Z-ORDER
* Databricks Workflows
* Pipeline Orchestration

---

# 🚀 Project Outcome

**Supply Chain Lakehouse** demonstrates an end-to-end Data Engineering workflow that takes raw supply-chain data through ingestion, cleaning, transformation, business logic, incremental processing, validation, Delta Lake optimization, and automated orchestration.

The project focuses on building a **reliable and maintainable data pipeline using modern Lakehouse architecture and Delta Lake capabilities**.
