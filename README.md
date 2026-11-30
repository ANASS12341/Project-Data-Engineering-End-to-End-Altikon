# Atlikon × SportsBar: End-to-End Data Engineering Project on Databricks

An end-to-end data engineering project that integrates the data of an acquired startup (**SportsBar**, OLTP source) into the analytics platform of a parent company (**Atlikon**, OLAP Gold layer), using the **Medallion architecture** on **Databricks**.

---

##  Business Context

Atlikon already has a Gold layer with a `fact_orders` table and dimension tables (`dim_customer`, `dim_product`, ...).

The company decided to acquire a startup, **SportsBar**. Its data comes from an **OLTP** system and is not ready for analytics. The goal is to:

1. Transform SportsBar's data through the Bronze → Silver → Gold layers.
2. Load the historical data.
3. Process the daily incremental files automatically.
4. Merge the child (SportsBar) Gold data with the parent (Atlikon) Gold data.
5. Expose the result to BI users through a dashboard and Genie.

---

##  Architecture
![project_architecture.png](./project_architecture.png "project_architecture.png")

```
S3 (Raw Data) ──► Lakeflow Jobs ──► Bronze ──► Silver ──► Gold (Child)
      │                                                        │
      └──► Archive                                             ▼
                                              Merge with parent Gold
                                                               │
                                                               ▼
                                          Gold Analytics Table (Parent)
                                                               │
                                                               ▼
                                          Serving Layer: Dashboards + Genie
```

| Layer | Description |
|-------|-------------|
| **Landing / Raw** | Daily files arrive in an S3 landing folder. Processed files are moved to an `Archive` folder. |
| **Bronze** | Raw ingestion of the source data, without business transformation. |
| **Silver** | Cleaning, standardization and transformation of the data. |
| **Gold (Child)** | Star schema: `sb_fact_orders`, `sb_dim_customers`, `sb_dim_products`. |
| **Gold (Parent)** | SportsBar Gold data merged with Atlikon's Gold analytics table. |
| **Serving** | `Sales Insights` dashboard and Genie. |

Governance and cataloging are handled with **Unity Catalog**.

---

##  Tech Stack

- **Databricks** (Free Edition, serverless compute)
- **Lakeflow Jobs** (orchestration and daily scheduling)
- **Unity Catalog**
- **AWS S3** (landing and archive storage)
- **Databricks Notebooks**: [PySpark]
- **Delta Lake**:
- **Databricks Dashboards** and **Genie**

---

##  Repository Structure



```
.
├── notebooks/
│   ├── historical_load/
│   ├── incremental_load/
│   │   ├── 1_customer_data_processing
│   │   ├── 2_products_data_processing
│   │   ├── 3_pricing_data_processing
│   │   └── 2_incremental_load_fact
│   └── gold/
├── sql/
│   └── flat_table_view.sql
├── docs/
│   ├── architecture.png
│   └── job_run.png
└── README.md
```

---

##  Pipeline Overview
![PIPELINE.png](./PIPELINE.png "PIPELINE.png")

### 1. Historical Load
The historical SportsBar data is processed through Bronze → Silver → Gold to build:
- `sb_fact_orders`
- `sb_dim_customers`
- `sb_dim_products`
- `sb_dim_gross_price`
### 2. Incremental Load
A Lakeflow Job named **FMCG Incremental update** runs on a **daily schedule** and processes the files landing in the S3 folder. It chains four notebook tasks:

1. `1_customer_data_processing`
2. `2_products_data_processing`
3. `3_pricing_data_processing`
4. `2_incremental_load_fact`

All tasks run on serverless compute. A manual run completed successfully in **2 min 40 s** (Nov 23, 2026).

### 3. Parent + Child Gold Merge
The child Gold tables are merged with the parent Gold analytics table, so Atlikon and SportsBar data can be analyzed together.

### 4. Denormalization
A **flat table view** is created by joining the fact table and the dimension tables (star schema), which simplifies BI consumption.

### 5. Serving Layer
- **Sales Insights** dashboard built on the flat table.
- **Genie** dashboards: *in progress*.

---

##  Data Model (Star Schema)

| Table | Type | Description |
|-------|------|-------------|
| `sb_fact_orders` | Fact | SportsBar orders  |
| `sb_dim_customers` | Dimension | SportsBar customers |
| `sb_dim_products` | Dimension | SportsBar products |
| `sb_dim_gross_price` | Dimension | SportsBar gross_price |


## Dashboard 
https://dbc-8f991332-8959.cloud.databricks.com/dashboardsv3/01f1e811cd551fab86b36b5bf4d21104/published?o=7474654883789939
![image_1796044930005.png](./image_1796044930005.png "image_1796044930005.png")
##  How to Run

1. Clone the repository:
   ```bash
   git clone https://github.com/ANASS12341/Project-Data-Engineering-End-to-End-Altikon.git
   ```
2. Import the notebooks into your Databricks workspace.
3. Configure the S3 locations (raw and archive) and the Unity Catalog catalog/schemas.
4. Run the historical load notebooks.
5. Create the Lakeflow Job with the four incremental tasks and set a daily schedule.
6. Create the flat table view and build the dashboard on top of it.

---

##  Data

The project uses  synthetic data only. No confidential or personal data is included.

---

##  Key Learnings

- Designing a Medallion architecture for an OLTP-to-OLAP migration
- Handling historical and incremental loads
- Orchestrating notebooks with Lakeflow Jobs
- Merging data from two organizations into a single Gold layer
- Preparing a flat table for BI and natural-language analytics with Genie

---

##  Next Steps

- Add data quality checks

---

##  Author

**OUCHTOUBANE ANASS**
[https://www.linkedin.com/in/anass-ouchtoubane-910b192a6/] · [https://github.com/ANASS12341]
