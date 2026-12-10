# PySpark + Databricks Medallion Architecture ELT Project

## Project Overview

This project demonstrates an end-to-end ELT (Extract, Load, Transform) pipeline using **PySpark** and **Databricks** following the **Medallion Architecture (Bronze → Silver → Gold)**.

The project starts with raw CSV files, loads them into Delta Lake tables, performs data cleaning and validation, builds dimension and fact tables, creates an analytical data mart, and exports the final dataset in Parquet format.

---

## Tech Stack

- Databricks
- Apache Spark (PySpark)
- Delta Lake
- Unity Catalog
- Python
- Parquet

---

## Architecture

```
CSV Files
    │
    ▼
Bronze Layer
(Raw Delta Tables)
    │
    ▼
Silver Layer
(Cleaned & Validated Data)
    │
    ▼
Gold Layer
(Dimension Tables,
Fact Tables,
Sales Mart)
    │
    ▼
Parquet Export
```

---

## Project Workflow

### Step 1 – Create Unity Catalog Schemas

Created three schemas:

- pyspark_bronze
- pyspark_silver
- pyspark_gold

---

### Step 2 – Create Volume

Created a managed Volume and uploaded:

- customers.csv
- orders.csv
- order_items.csv
- products.csv
- country_region.csv

---

### Step 3 – Read Raw CSV Files

Loaded CSV files using PySpark.

Example:

```python
spark.read.option("header", True)\
          .option("inferSchema", False)\
          .csv(path)
```

---

### Step 4 – Load Bronze Tables

Saved raw datasets as Delta tables.

Tables created:

- customers
- orders
- order_items
- products
- country_region

---

### Step 5 – Create Helper Functions

Implemented reusable helper functions such as:

- save_delta()
- read_bronze()
- read_silver()
- require_empty()
- check_key()

These reduced code duplication and simplified data validation.

---

### Step 6 – Silver Data Cleaning

Performed data standardization:

- Trimmed spaces
- Converted text to uppercase/lowercase
- Standardized status values
- Cleaned country codes

---

### Step 7 – Data Type Conversion

Converted string columns into proper data types.

Examples:

- order_date → Date
- quantity → Integer
- line_number → Integer
- unit_price → Decimal

Used:

```python
try_cast()
```

to safely handle invalid values.

---

### Step 8 – Data Validation

Validated:

- Missing values
- Duplicate primary keys
- Invalid data
- Referential integrity using joins

---

### Step 9 – Save Silver Tables

Persisted cleaned datasets into the Silver layer.

---

### Step 10 – Build Customer Dimension

Created:

```
dim_customers
```

using a Left Join between

- Customers
- Country Region

Added:

- Region

---

### Step 11 – Build Order Line Fact Table

Created:

```
fct_order_lines
```

Performed:

- Filter completed orders
- Join Orders
- Join Products
- Calculate Line Revenue

Formula:

```
Line Revenue = Quantity × Unit Price
```

---

### Step 12 – Build Daily Sales Mart

Aggregated sales by date.

Calculated:

- Order Count
- Line Count
- Units Sold
- Revenue

Created:

```
mart_daily_sales
```

---

### Step 13 – Export to Parquet

Exported Gold fact table as partitioned Parquet files.

Partition:

```
order_date
```

Compression:

```
Snappy
```

---

### Step 14 – Read Back and Verify

Loaded exported Parquet files and verified:

- Schema
- Row counts
- Data integrity
- Partition pruning
- Round-trip validation

---

## Final Data Model

### Bronze

- customers
- orders
- order_items
- products
- country_region

### Silver

- customers
- orders
- order_items
- products
- country_region

### Gold

- dim_customers
- fct_order_lines
- mart_daily_sales

---

## Data Quality Checks

Implemented validations for:

- Missing values
- Duplicate keys
- Invalid status values
- Invalid quantities
- Invalid prices
- Invalid dates
- Missing regions
- Broken foreign keys
- Schema verification

---

## Skills Demonstrated

- PySpark DataFrames
- Spark SQL
- Delta Lake
- Unity Catalog
- ELT Pipeline Design
- Medallion Architecture
- Data Cleaning
- Data Validation
- Joins
- Aggregations
- Window Functions (basic)
- Parquet
- Data Quality Checks
- Dimensional Modeling
- Fact & Dimension Tables

---

## Project Outcome

Successfully built a complete ELT pipeline that:

- Loaded raw CSV data into Bronze Delta tables.
- Cleaned and validated data in the Silver layer.
- Built Gold dimension and fact tables.
- Created a daily sales mart for analytics.
- Exported partitioned Parquet datasets.
- Verified data consistency through automated validation checks.

---

## Repository Structure

```
.
├── notebooks/
│   ├── 01_Bronze_Loading
│   ├── 02_Silver_Transformation
│   ├── 03_Gold_Modeling
│   ├── 04_Data_Mart
│   └── 05_Parquet_Export
│
├── sample-data/
│   ├── customers.csv
│   ├── orders.csv
│   ├── order_items.csv
│   ├── products.csv
│   └── country_region.csv
│
└── README.md
```

---

## Author

**Muhammed Sahil R M**

Computer Science Engineer | Aspiring Data Engineer

Skills:

- Python
- SQL
- PySpark
- Databricks
- Delta Lake
- dbt
- Pandas
- Apache Spark
