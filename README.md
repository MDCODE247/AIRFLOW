# LaunchSentiment – Wikipedia Pageviews Sentiment Pipeline

## 📌 Project Overview
LaunchSentiment is a project built with **Apache Airflow**.  
The goal is to design and orchestrate a complete **ETL (Extract, Transform, Load)** pipeline that uses Wikipedia pageview data as a **proxy for market sentiment** toward major technology companies.

The assumption is simple:
- 📈 **More pageviews → higher public interest → positive sentiment**
- 📉 **Fewer pageviews → declining interest → negative sentiment**

This project is aimed at demonstrating real-world data engineering skills including orchestration, ingestion, transformation, storage, idempotence, and analysis.

---

## 🏗 Architecture Overview

```
Wikimedia Dumps (HTTP)
        |
        v
Download (PythonOperator)
        |
        v
Extract (.gz → text)
        |
        v
Filter Company Pages
        |
        v
Load into SQLite DB
        |
        v
SQL Analysis (Top Viewed Company)
```

All steps are orchestrated using **Apache Airflow** and executed inside **Docker**.

---

## 🧰 Tech Stack

- **Apache Airflow 2.8**
- **Docker & Docker Compose**
- **Python 3.12**
- **SQLite**
- **Requests**
- **Pendulum**
- **Gzip / CSV**

---

## 📂 Project Structure

```
launchsentiment/
│
├── dags/
│   └── wiki_pageviews_dag.py
│
├── data/
│   ├── raw/          # downloaded .gz files
│   ├── extracted/   # decompressed text files
│   ├── processed/   # filtered CSV output
│   └── pageviews.db # SQLite database
│
├── docker-compose.yml
├── requirements.txt
└── README.md
```

---

## 📥 Data Source

- Wikimedia Pageviews Dumps  
  https://dumps.wikimedia.org/other/pageviews/

- Example file used:
```
pageviews-20251210-160000.gz
```
This represents **hourly pageviews at 4PM on Dec 10, 2025**.

---

## 🎯 Companies Tracked

- Amazon
- Apple (`Apple_Inc.`)
- Facebook
- Google
- Microsoft

---

## 🔄 DAG Workflow Explained

### 1️⃣ download_pageviews
- Downloads the compressed Wikipedia pageviews file
- Handles network errors gracefully
- Saves file to `/data/raw`

### 2️⃣ extract_pageviews
- Decompresses `.gz` into plain text
- Stores output in `/data/extracted`

### 3️⃣ filter_companies
- Reads millions of pageview records
- Filters only selected company pages
- Writes clean CSV to `/data/processed`

### 4️⃣ load_to_database
- Creates SQLite database if not exists
- Ensures **idempotence** by clearing old records
- Loads fresh data into `pageviews` table

### 5️⃣ analyze_results
- Runs SQL aggregation query
- Identifies the company with highest views
- Prints result in Airflow logs

---

## 📊 Example SQL Analysis

```sql
SELECT page, MAX(views) AS max_views
FROM pageviews
GROUP BY page
ORDER BY max_views DESC
LIMIT 1;
```

---

## ▶️ How to Run the Project

### 1️⃣ Start Airflow
```bash
docker compose up -d
```

### 2️⃣ Open Airflow UI
```
http://localhost:8080
```

Login:
```
username: admin
password: admin
```

### 3️⃣ Trigger the DAG
- Enable `wiki_pageviews`
- Trigger manually from UI

---

## 📦 requirements.txt

```text
requests
pendulum
```

Install locally (optional):
```bash
pip install -r requirements.txt
```

> Note: Airflow containers already include most dependencies.

---

## ⚠️ Common Issues & Solutions

### Wikimedia 503 Error
- This is normal (rate-limiting)
- Airflow retries automatically

### Port 8080 in use
```bash
docker compose down --remove-orphans
docker compose up -d
```

---

## ✅ Best Practices Implemented

- Idempotent database loads
- Retries & retry delays
- Clear task separation
- Dockerized environment
- Airflow 2.x compliant DAG
- No deprecated arguments

---

## 🧠 What This Project Demonstrates

✔ Real-world ETL pipeline  
✔ Airflow orchestration skills  
✔ Data ingestion from public APIs  
✔ File-based processing  
✔ SQL-based analytics  
✔ Production thinking  

---

## 🚀 Possible Extensions

- Switch SQLite → PostgreSQL
- Parameterize date/hour dynamically
- Add Slack / Email alerts
- Add dashboard (Superset / Metabase)
- Deploy on cloud VM

---

## 👤 Author

**Mohammed Abubakar**  

---

## 📜 License
This project is for educational and demonstration purposes.
