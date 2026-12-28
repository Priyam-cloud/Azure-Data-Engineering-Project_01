# Azure Retail Data Engineering Project

End-to-end retail analytics pipeline on Azure: **Azure Data Factory → Azure Data Lake Storage Gen2 → Azure Databricks (PySpark)**, following the medallion architecture (Bronze → Silver → Gold).

> Built from chapter-wise notes of a video course that walks through an end-to-end retail pipeline: ingestion, storage, transformation, and delivery of five datasets — categories, products, sales, stores, and warranty.

[![Azure](https://img.shields.io/badge/Azure-Data%20Factory-blue?style=for-the-badge&logo=microsoft-azure)](https://azure.microsoft.com/products/data-factory)
[![ADLS Gen2](https://img.shields.io/badge/ADLS%20Gen2-Data%20Lake-0089D6?style=for-the-badge&logo=microsoft-azure)](https://azure.microsoft.com/services/storage/data-lake-storage)
[![Databricks](https://img.shields.io/badge/Databricks-PySpark-FF3621?style=for-the-badge&logo=databricks)](https://databricks.com/)
[![Parquet](https://img.shields.io/badge/Format-Parquet-26A69A?style=for-the-badge&logo=apache-spark)](https://parquet.apache.org/)
[![Python](https://img.shields.io/badge/Language-Python-3776AB?style=for-the-badge&logo=python)](https://www.python.org/)

---

## <details><summary>📖 Table of Contents</summary>

- [Business Problem](#-business-problem)
- [Architecture](#-architecture)
- [Repository Structure](#-repository-structure)
- [Datasets](#-datasets)
- [Medallion Layers](#-medallion-layers)
- [Chapter-Wise Guide](#-chapter-wise-guide)
- [Setup Instructions](#-setup-instructions)
- [Quick Start](#-quick-start)
- [Transformations (Bronze → Silver)](#-transformations-bronze-to-silver)
- [Verification](#-verification)
- [Interview Talking Points](#-interview-talking-points)
- [Roadmap](#-roadmap)
- [License](#-license)

</details>

---

## 🎯 Business Problem

A retail company sells electronics across many stores. It generates purchase, store, sales, product-launch, and warranty data scattered across files. The business wants answers to four questions:

1. How much revenue are we generating?
2. Which products sell the most?
3. Which stores perform best?
4. Which products draw the most warranty claims?

The raw data is dirty — duplicate records, missing values, inconsistent column names, and wrong data types. A data engineer must ingest, clean, transform, and make it dependable for analytics.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    subgraph Ingestion["Ingestion & Orchestration"]
        ADF[Azure Data Factory]
    end

    subgraph Storage["Storage — ADLS Gen2 (Medallion)"]
        B[Bronze<br/>Raw CSV]
        S[Silver<br/>Cleaned Parquet]
        G[Gold<br/>Curated]
    end

    subgraph Transformation["Transformation — Databricks (PySpark)"]
        DB[Databricks Cluster<br/>PySpark Notebooks]
    end

    subgraph Sources["Source Data"]
        GH[GitHub / CSV Files]
    end

    Sources -->|HTTP Linked Service| ADF
    ADF -->|Copy Activity| B
    B -->|Read via abfss://| DB
    DB -->|Write Parquet| S
    S -->|Aggregations| G

    style ADF fill:#0089D6,stroke:#333,stroke-width:2px
    style DB fill:#FF3621,stroke:#333,stroke-width:2px
```

| Stage | Service | Responsibility |
|-------|---------|----------------|
| Ingestion & Orchestration | Azure Data Factory (ADF) | Moves data from source into the lake |
| Storage | ADLS Gen2 | Holds data in medallion layers |
| Transformation | Azure Databricks (PySpark) | Cleans and enriches data |

---

## 📁 Repository Structure

```text
azure-retail-data-engineering/
├── data/                      # Raw source CSV files (5 datasets)
│   ├── category.csv
│   ├── products.csv
│   ├── sales.csv
│   ├── stores.csv
│   └── warranty.csv
├── parameters/                # ADF dynamic pipeline metadata JSON
│   └── pipeline-parameters.json
├── notebooks/                 # Databricks notebooks
│   └── silver-layer-data-transformation.ipynb
├── adf/                       # Azure Data Factory pipeline exports
│   └── dynamic-ingestion-pipeline.json
├── docs/                      # Architecture diagrams & notes
├── .gitignore
└── README.md
```

---

## 📊 Datasets

Five datasets stand in for real source systems (SQL, ERP, APIs):

| Dataset | Role | Key Columns |
|---------|------|-------------|
| `category` | Product categories | `category_id`, `category_name` |
| `products` | Product details | `Product_ID`, `Product_Name`, `Category_ID`, `Launch_Date`, `Price` |
| `sales` | Sales transactions | `sale_id`, `sale_date`, `store_id`, `product_id`, `quantity` |
| `stores` | Store information | `Store_ID`, `Store_Name`, `City`, `Country` |
| `warranty` | Claims & repair status | `claim_id`, `claim_date`, `sale_id`, `repair_status` |

Data-quality issues present in the raw files: duplicates, nulls, inconsistent column names, wrong data types.

---

## 🥉🥈🥇 Medallion Layers

| Layer | Container | Format | Description | Permissions |
|-------|-----------|--------|-------------|-------------|
| Bronze | `bronze` | CSV | Raw data exactly as received; reprocess if transformation fails | Restricted |
| Silver | `silver` | Parquet | Cleaned, standardized, enriched data | Analytics team |
| Gold | `gold` | Parquet | Curated, business-ready datasets (out of scope in video) | BI / Reporting |

> Parquet is columnar and compresses efficiently — ideal for analytics workloads.

---

## 📚 Chapter-Wise Guide

| Chapter | Topic | Key Takeaway |
|---------|-------|--------------|
| 1 | Introduction | Tools matter less than how they combine to solve a business problem |
| 2 | What a Data Engineer Does | Build pipelines that move, clean, and deliver trustworthy data |
| 3 | Business Scenario | Five datasets, four business questions, dirty source data |
| 4 | Architecture | ADF ingestion, ADLS storage, Databricks transformation; medallion layers |
| 5 | Azure Resources | Resource group first, meaningful name, region near you |
| 6 | ADLS Gen2 Setup | Globally unique name, Standard LRS, hierarchical namespace, Hot tier |
| 7 | ADF Setup | Data factory in same resource group; bronze/silver/gold containers |
| 8 | Dynamic ADF Pipelines | Lookup → ForEach → Copy; parameterized via JSON metadata |
| 9 | Databricks Setup | Single-node cluster, LTS runtime, auto-termination (~20 min) |
| 10 | Databricks → ADLS | Service principal, Entra ID, client secret, Storage Blob Data Contributor |
| 11 | Reading Data with PySpark | `spark.read`, `abfss://`, `header=true`, `inferSchema=true`, lazy evaluation |
| 12 | Bronze → Silver | Per-dataset cleaning, joins, enrichment, Parquet write modes |
| 13 | Project Summary | Ingestion, connection, transformation delivered; gold + Synapse/Power BI remain |

---

## ⚙️ Setup Instructions

### 1. Azure Resources
1. Create a **resource group** (logical container for all project resources).
2. Create a **storage account** (ADLS Gen2):
   - Globally unique name
   - Standard performance, **LRS** redundancy, **Hot** access tier
   - Enable **hierarchical namespace**
3. Create three containers: `bronze`, `silver`, `gold`
4. Create a **Data Factory** in the same resource group; launch Studio.
5. Create a **Databricks workspace** in the same resource group; create a single-node cluster on an LTS runtime with auto-termination.

### 2. Secure Connectivity (Databricks → ADLS)
1. Register an app in **Microsoft Entra ID**; copy **Client (Application) ID** and **Tenant ID**.
2. Create a **client secret** and copy its **Value** (shown only once).
3. In the storage account **IAM**, assign **Storage Blob Data Contributor** to the app.
4. In production, store the secret in **Azure Key Vault** or a **Databricks secret scope** — never in notebook code.
5. Configure Spark OAuth: auth type, provider, client ID, secret, token endpoint.

### 3. Dynamic ADF Pipeline
1. Create linked services: HTTP (GitHub, anonymous) and ADLS Gen2.
2. Upload a JSON metadata file (one object per dataset: `p_relative_url`, `p_sink_folder`, `p_sink_file_name`) to a `parameters` container.
3. Build: **Lookup** (read JSON, *First row only* unchecked) → **ForEach** (`@activity('Lookup').output.value`) → **Copy** inside the loop using `item().p_relative_url`, `item().p_sink_folder`, `item().p_sink_file_name`.
4. Debug, check files in `bronze`, then **Publish All**.

---

## 🚀 Quick Start

<details>
<summary>Clone and explore the raw data</summary>

```bash
git clone https://github.com/<your-username>/azure-retail-data-engineering.git
cd azure-retail-data-engineering

# Inspect dataset headers
head -3 data/category.csv
head -3 data/products.csv
head -3 data/sales.csv
head -3 data/stores.csv
head -3 data/warranty.csv
```
</details>

<details>
<summary>Run the PySpark silver transformation (Databricks)</summary>

1. Create a notebook named **"silver layer data transformation"** and attach it to your cluster.
2. Set Spark OAuth config with your storage account, client ID, tenant ID, and secret.
3. Read each dataset:

```python
df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv("abfss://bronze@<storage>.dfs.core.windows.net/<folder>/<file>")
```

4. Apply the per-dataset transformations below and write to `silver` as Parquet:

```python
df.write.format("parquet").mode("overwrite").save("abfss://silver@<storage>.dfs.core.windows.net/<folder>/")
```
</details>

---

## 🔄 Transformations (Bronze → Silver)

Each transformation produces a **new DataFrame** — the original stays intact.

| Dataset | Transformations |
|---------|-----------------|
| **Category** | `dropDuplicates` on `category_id`, filter null IDs, `trim()` on `category_name` |
| **Products** | Rename columns to lowercase with underscores; `to_date()` on `launch_date` (MM-dd-yyyy); cast `price` to `decimal(10,2)` |
| **Sales** | Convert `sale_date`; keep `quantity > 0`; drop duplicate `sale_id`; inner join with products for price; add `total_amount = quantity × price`; add `sales_year`, `sales_month` |
| **Stores** | Rename columns; `dropDuplicates` on `store_id` |
| **Warranty** | `to_date()` on `claim_date`; `upper()` on `repair_status` |

**Write mode:** `overwrite` replaces existing data (use carefully); `append` adds to it.

**Why `decimal(10,2)`?** Fixed precision for money — unlike floating point.

---

## ✅ Verification

After each write, check the output folders in the **silver** container:

```text
silver/
├── category/
├── products/
├── sales/
├── stores/
└── warranty/
```

Then in Databricks:
- `display(df)` to inspect transformed DataFrames
- `groupBy` aggregations for revenue, top products, top stores, warranty claims
- Build charts: **bar** (category comparisons), **line** (time sequences), **pie/donut** (proportions, few categories)

---

## 💬 Interview Talking Points

- Explain the **business problem** first, then ingestion, storage, transformation, delivery — not only the tools.
- **Authentication** proves identity; **authorization** controls what that identity may do.
- Use a **service principal**, not a personal account; least privilege; rotate secrets.
- **Lazy evaluation**: Spark builds a plan and runs it only on an action (`display()`, `write`).
- **Inner join** returns only sales whose product exists — a deliberate data-quality decision.
- Dynamic pipeline benefit: new files need only a new JSON entry, no pipeline redesign.
- `overwrite` vs `append`: choose write mode deliberately based on reprocessing needs.

---

## 🗺️ Roadmap

- [x] ADF dynamic ingestion into Bronze
- [x] Databricks → ADLS secure connection
- [x] PySpark cleaning & enrichment to Silver (Parquet)
- [ ] Gold layer — curated, business-ready datasets
- [ ] Serving layer — Azure Synapse Analytics
- [ ] Reporting — Power BI dashboards

---

## 📄 License

MIT. Feel free to use this as a template for your own Azure data engineering projects.
