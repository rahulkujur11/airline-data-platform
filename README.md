# ✈️ Airline Data Platform

### Medallion Architecture on Databricks (Bronze → Silver → Gold)

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks\&logoColor=white)
![AWS](https://img.shields.io/badge/AWS-232F3E?logo=amazonaws\&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-0A2C3F?logo=delta\&logoColor=white)
![Unity Catalog](https://img.shields.io/badge/Unity_Catalog-Governance-blue)
![Status](https://img.shields.io/badge/Status-Production_Ready-brightgreen)

A modern airline analytics platform built using Databricks Medallion Architecture delivering clean, governed, analytics-ready data for BI and reporting.

---

## 🏗️ Architecture

```
Source Systems
     ↓
🥉 Bronze — Raw ingestion & auditing
     ↓
🥈 Silver — Cleansing & conformance
     ↓
🥇 Gold — Star schema & metrics
     ↓
📊 BI Tools / Dashboards
```

---

## 🥉 Bronze Layer — Raw Data

**Purpose**

✔ Schema enforcement
✔ Type casting
✔ Minimal transformations
✔ Full audit trail (`etl_loaded_ts`)

**Tables**

| Table                   | Description                 |
| ----------------------- | --------------------------- |
| boarding_pass_events    | Passenger boarding records  |
| flight_operations       | Flight leg operational data |
| seat_inventory_snapshot | Seat availability snapshots |
| aircraft_configuration  | Aircraft capacity details   |
| ticket_segment_revenue  | Revenue per ticket segment  |
| route_distance          | Airport pair distances      |

---

## 🥈 Silver Layer — Cleansed & Conformed

**Transformations**

* Business key generation (`flight_leg_id`)
* Deduplication
* Data quality filters
* Standardization

**Tables**

| Table                  | Rule Applied         |
| ---------------------- | -------------------- |
| boarding_pass_events   | BOARDED only         |
| flight_operations      | OPERATED only        |
| ticket_segment_revenue | Valid revenue        |
| route_distance         | Cleansed master data |

---

## 🥇 Gold Layer — Analytics Ready

### 📐 Dimensions

| Dimension   | Description         |
| ----------- | ------------------- |
| dim_date    | Calendar attributes |
| dim_airport | Airport master      |
| dim_flight  | Flight master       |

### 📊 Facts

| Fact Table                     | Grain               | Key Metrics                  |
| ------------------------------ | ------------------- | ---------------------------- |
| fact_passenger_segment_revenue | Passenger × Segment | revenue, distance            |
| fact_flight_revenue            | Flight leg          | total revenue, ASM           |
| fact_load_factor               | Flight × Snapshot   | seats sold, capacity, load % |

---

## 📈 Business Metrics

| Metric      | Formula                      |
| ----------- | ---------------------------- |
| RPM         | passengers × distance        |
| Yield       | revenue / RPM                |
| ASM         | seat capacity × distance     |
| RASM        | revenue / ASM                |
| Load Factor | seats sold / seats available |

---

## 🚀 Getting Started

### Create Catalog

```sql
CREATE CATALOG IF NOT EXISTS airline_prod;
CREATE SCHEMA IF NOT EXISTS airline_prod.bronze;
CREATE SCHEMA IF NOT EXISTS airline_prod.silver;
CREATE SCHEMA IF NOT EXISTS airline_prod.gold;
```

### Run Pipelines

```bash
ingestion/load_into_bronze_delta_tables.py
ingestion/load_into_silver_delta_tables.py
ingestion/load_into_gold_rpm_yield.py
ingestion/load_into_gold_rasm.py
ingestion/load_into_gold_load_factor.py
```

---

## 📁 Project Structure

```
airline-data-platform/
├── ingestion/
│   ├── load_into_bronze_delta_tables.py
│   ├── load_into_silver_delta_tables.py
│   ├── load_into_gold_rpm_yield.py
│   ├── load_into_gold_rasm.py
│   ├── load_into_gold_load_factor.py
│   └── boarding_pass_events.py
└── README.md
```

---

## 🔑 Design Patterns

### Composite Business Keys

```python
flight_leg_id = concat_ws("_", flight_number, flight_date, leg_sequence)
```

### Idempotent Loads

* Overwrite mode
* Deterministic transformations
* Primary key deduplication

### Surrogate Keys

Used in dimensions and referenced in facts

---

## ⚙️ Configuration

```python
CATALOG = "airline_prod"
SILVER = "silver"
GOLD = "gold"
WRITE_MODE = "overwrite"
```

---

## ✅ Data Quality

**Silver Layer**

* Valid statuses only
* Null checks

**Gold Layer**

* Referential integrity
* Revenue & distance validation

---

## 🔐 Governance

* Unity Catalog
* Table-level permissions
* Audit timestamps
* Delta lineage

---

## 📚 Contributors

Data Engineering Team – Acespire Consulting

---

## 📜 License

Internal use only – Acespire Consulting

---

**Last Updated:** February 2026
**Platform:** Databricks on AWS
**Format:** Delta Lake
