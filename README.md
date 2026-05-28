# 🛒 RetailFlow — Real-Time Retail Data Pipeline

![Python](https://img.shields.io/badge/Python-3.11-blue?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5.0-orange?logo=apachespark&logoColor=white)
![Kafka](https://img.shields.io/badge/Apache%20Kafka-3.x-231F20?logo=apachekafka&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.0.0-00ADD8?logo=databricks&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-336791?logo=postgresql&logoColor=white)
![Grafana](https://img.shields.io/badge/Grafana-10.x-F46800?logo=grafana&logoColor=white)
![License](https://img.shields.io/badge/License-MIT-green)

> A production-pattern, end-to-end streaming data pipeline that ingests real-time retail events from Apache Kafka, processes them through a **Bronze → Silver → Gold** Delta Lake lakehouse, syncs to PostgreSQL, and visualises live metrics in Grafana — orchestrated automatically with cron.

---

## 🏗️ Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        RetailFlow Pipeline                              │
│                                                                         │
│  ┌──────────────┐     ┌──────────────┐     ┌───────────────────────┐   │
│  │ Kafka        │────▶│ Kafka Broker │────▶│  BRONZE Layer         │   │
│  │ Producer     │     │ (retail-     │     │  (Raw Delta Lake)     │   │
│  │ (simulate    │     │  events)     │     │  delta_lake/bronze/   │   │
│  │  sales data) │     └──────────────┘     └──────────┬────────────┘   │
│  └──────────────┘                                     │                │
│                                                        ▼                │
│                                             ┌───────────────────────┐   │
│                                             │  SILVER Layer         │   │
│                                             │  (Cleaned + Enriched) │   │
│                                             │  delta_lake/silver/   │   │
│                                             └──────────┬────────────┘   │
│                                                        │                │
│                                                        ▼                │
│                                             ┌───────────────────────┐   │
│                                             │  GOLD Layer           │   │
│                                             │  (Aggregated KPIs)    │   │
│                                             │  delta_lake/gold/     │   │
│                                             └──────────┬────────────┘   │
│                                                        │                │
│                              ┌─────────────────────────┘                │
│                              ▼                                          │
│                   ┌──────────────────┐       ┌──────────────────────┐  │
│                   │   PostgreSQL     │──────▶│      Grafana         │  │
│                   │   (Serving DB)   │       │  (Live Dashboards)   │  │
│                   └──────────────────┘       └──────────────────────┘  │
│                                                                         │
│   ⏰ Orchestration: cron job runs every 10 minutes automatically        │
└─────────────────────────────────────────────────────────────────────────┘
```

---

## 🧰 Tech Stack

| Layer           | Technology            | Version  | Purpose                                      |
|-----------------|-----------------------|----------|----------------------------------------------|
| Streaming       | Apache Kafka          | 3.x      | Real-time event ingestion from retail stores |
| Processing      | PySpark               | 3.5.0    | Distributed data transformation at scale     |
| Storage         | Delta Lake            | 3.0.0    | ACID-compliant lakehouse (Bronze/Silver/Gold) |
| Serving DB      | PostgreSQL            | 15       | Queryable Gold layer for dashboards          |
| Visualisation   | Grafana               | 10.x     | Live KPI dashboards and trend charts         |
| Orchestration   | cron (macOS)          | native   | Automated pipeline scheduling (every 10 min) |
| Language        | Python                | 3.11     | Pipeline logic, Kafka producer/consumer       |

---

## 📁 Project Structure

```
retailflow/
├── README.md                        # You are here
├── run_pipeline.sh                  # Main pipeline orchestration script
├── pipeline.log                     # Auto-generated run logs
├── requirements.txt                 # Python dependencies
├── Dockerfile                       # (Optional) Airflow Docker image
├── docker-compose.yml               # (Optional) Airflow stack
│
├── streaming/
│   ├── kafka_producer.py            # Simulates retail sales events → Kafka
│   └── kafka_to_bronze.py           # Kafka consumer → Bronze Delta Lake
│
├── spark_jobs/
│   ├── transform_silver.py          # Bronze → Silver (clean, deduplicate, enrich)
│   └── build_gold.py                # Silver → Gold (aggregate KPIs)
│
├── scripts/
│   └── gold_to_postgres.py          # Gold Delta Lake → PostgreSQL sync
│
├── dags/
│   └── retailflow_dag.py            # Airflow DAG (optional, cron used instead)
│
└── delta_lake/
    ├── bronze/                      # Raw ingested data (partitioned by date)
    ├── silver/                      # Cleaned and enriched data
    └── gold/
        ├── daily_revenue/           # Daily revenue aggregates
        ├── top_products/            # Top-selling products
        └── store_monthly_growth/    # Month-over-month store growth
```

---

## 🚀 Getting Started

### Prerequisites

| Tool        | Install Command                                           |
|-------------|-----------------------------------------------------------|
| Python 3.11 | `brew install python@3.11`                               |
| Java 17     | `brew install openjdk@17`                                |
| Apache Kafka| `brew install kafka`                                     |
| PostgreSQL  | `brew install postgresql@15`                             |
| PySpark     | `pip install pyspark==3.5.0`                             |
| Delta Lake  | Bundled via `spark-submit --packages` (auto-downloaded)  |
| Grafana     | `brew install grafana`                                   |

### 1. Clone the repository

```bash
git clone https://github.com/<YOUR-USERNAME>/retailflow.git
cd retailflow
pip install -r requirements.txt
```

### 2. Start Kafka

```bash
# Start ZooKeeper
zookeeper-server-start /opt/homebrew/etc/kafka/zookeeper.properties &

# Start Kafka broker
kafka-server-start /opt/homebrew/etc/kafka/server.properties &

# Create the topic
kafka-topics --create --topic retail-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 3. Start streaming events into Bronze

```bash
# Terminal 1 — produce retail events
python3 streaming/kafka_producer.py

# Terminal 2 — consume into Bronze Delta Lake
python3 streaming/kafka_to_bronze.py
```

### 4. Run a full pipeline manually

```bash
./run_pipeline.sh
```

Expected output:
```
[HH:MM:SS] 🚀 Pipeline starting...
[HH:MM:SS] 🥈 Silver transform...
[HH:MM:SS] 🥇 Gold build...
[HH:MM:SS] 🐘 Postgres sync...
[HH:MM:SS] ✅ Pipeline done!
```

### 5. Check your Gold tables in PostgreSQL

```bash
psql -U postgres -d retailflow

\dt                          -- list all tables
SELECT * FROM gold_daily_revenue LIMIT 10;
SELECT * FROM gold_top_products LIMIT 10;
SELECT * FROM gold_store_monthly_growth LIMIT 10;
```

### 6. Connect Grafana

1. Open [http://localhost:3000](http://localhost:3000) (default: `admin` / `admin`)
2. Add PostgreSQL data source → host `localhost:5432`, database `retailflow`
3. Create dashboards using the Gold tables

---

## 🥇 Gold Layer Schemas

### `gold_daily_revenue`

| Column         | Type    | Description                          |
|----------------|---------|--------------------------------------|
| `sale_date`    | DATE    | The transaction date                 |
| `total_revenue`| DECIMAL | Total revenue across all stores      |
| `total_orders` | INTEGER | Number of orders placed              |
| `avg_order_val`| DECIMAL | Average value per order              |

### `gold_top_products`

| Column            | Type    | Description                        |
|-------------------|---------|------------------------------------|
| `product_id`      | VARCHAR | Unique product identifier          |
| `product_name`    | VARCHAR | Product display name               |
| `total_units_sold`| INTEGER | Total units sold across all stores |
| `total_revenue`   | DECIMAL | Total revenue from this product    |
| `rank`            | INTEGER | Revenue rank (1 = best seller)     |

### `gold_store_monthly_growth`

| Column          | Type    | Description                           |
|-----------------|---------|---------------------------------------|
| `store_id`      | VARCHAR | Unique store identifier               |
| `year_month`    | VARCHAR | Period (e.g. `2026-05`)              |
| `monthly_rev`   | DECIMAL | Total revenue for the month           |
| `prev_month_rev`| DECIMAL | Previous month's revenue              |
| `growth_pct`    | DECIMAL | Month-over-month growth percentage    |

---

## ⏰ Automated Scheduling (cron)

The pipeline runs automatically every **10 minutes** using macOS cron.

```bash
# View current schedule
crontab -l

# Output:
*/10 * * * * /Users/<username>/Projects/retailflow/run_pipeline.sh

# View live logs
tail -f ~/Projects/retailflow/pipeline.log
```

**Cron expression breakdown:**

| Field   | Value | Meaning         |
|---------|-------|-----------------|
| Minute  | `*/10`| Every 10 minutes|
| Hour    | `*`   | Every hour      |
| Day     | `*`   | Every day       |
| Month   | `*`   | Every month     |
| Weekday | `*`   | Every day       |

---

## 💡 What I Learned

### Lakehouse Architecture (Medallion Pattern)
Implemented the industry-standard **Bronze → Silver → Gold** pattern:
- **Bronze**: Raw, unmodified data exactly as received from Kafka — the "single source of truth"
- **Silver**: Cleaned, deduplicated, and type-cast data — ready for analysis
- **Gold**: Pre-aggregated KPI tables optimised for fast dashboard queries

### Delta Lake & ACID Transactions
- Delta Lake provides **ACID guarantees** on top of plain Parquet files — no more corrupt data from failed writes
- Used **schema evolution** to handle new fields from the Kafka stream without breaking existing reads
- Explored **time travel** (`VERSION AS OF`, `TIMESTAMP AS OF`) to query historical snapshots of data

### Apache Kafka Streaming
- Designed a **producer/consumer** pattern where the producer simulates retail point-of-sale events and the consumer writes micro-batches to Delta Lake
- Understood **topic partitioning** and **consumer group offsets** for exactly-once semantics
- Handled **backpressure** when the consumer lags behind the producer

### PySpark Transformations
- Used **DataFrame API** (not RDDs) for structured transformations — joins, window functions, aggregations
- Applied **`spark-submit`** with Maven package resolution (`--packages`) for Delta Lake and PostgreSQL JDBC drivers
- Configured **SparkSession** with Delta extensions and catalog settings

### Cron Orchestration
- Replaced Docker-based Airflow (blocked by corporate networking restrictions) with native **cron** orchestration
- Shell script with `set -e` ensures the pipeline halts on any step failure — no silent data corruption
- Append-only logging to `pipeline.log` for full run history and debugging

---

## 📊 Sample Grafana Dashboards

- **Daily Revenue Trend** — line chart from `gold_daily_revenue`, last 30 days
- **Top 10 Products** — horizontal bar chart from `gold_top_products`
- **Store Growth Heatmap** — month-over-month growth from `gold_store_monthly_growth`

---

## 🤝 Contributing

Pull requests are welcome! For major changes, please open an issue first to discuss what you'd like to change.

```bash
git checkout -b feature/my-improvement
git commit -m "feat: describe your change"
git push origin feature/my-improvement
# → Open a Pull Request on GitHub
```

---

## 📄 License

This project is licensed under the **MIT License** — see [LICENSE](LICENSE) for details.

---

<p align="center">
  Built with ❤️ as a portfolio project — demonstrating production-pattern data engineering on a local machine.
</p>
