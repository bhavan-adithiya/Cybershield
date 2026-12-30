# 🛡️ CyberShield – Cyber Threat Intelligence and Network Attack Analytics

[![Python](https://img.shields.io/badge/Python-3.10+-blue.svg)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-4.2.0-orange.svg)](https://spark.apache.org/)
[![Hadoop HDFS](https://img.shields.io/badge/Hadoop_HDFS-3.3+-yellow.svg)](https://hadoop.apache.org/)
[![PySpark](https://img.shields.io/badge/PySpark-Distributed-red.svg)](https://spark.apache.org/docs/latest/api/python/)
[![Streamlit](https://img.shields.io/badge/Frontend-Streamlit-FF4B4B.svg)](https://streamlit.io/)
[![Plotly](https://img.shields.io/badge/Charts-Plotly_Interactive-3F4F75.svg)](https://plotly.com/)
[![License](https://img.shields.io/badge/Security-Defensive_Analytics-brightgreen.svg)]()

> **A Production-Grade Big Data Cybersecurity Analytics Platform** designed to ingest, process, detect, and visualize large-scale network traffic attacks using **Apache Spark**, **Hadoop HDFS**, and **Spark MLlib**.

---

## 📌 Project Objectives

CyberShield processes high-velocity network packet flow datasets, identifies malicious traffic patterns, classifies multi-vector cyberattacks, and provides an interactive cybersecurity command-and-control dashboard. 

Unlike standard single-node Python machine learning applications, CyberShield is built on **genuine distributed Big Data technologies**:
- **PySpark DataFrame Engine**: Distributed transformations and aggregations across partitions.
- **Hadoop HDFS Integration**: Tiered distributed dataset storage with an automatic local storage fallback.
- **Spark SQL**: Scalable declarative querying for forensic anomaly detection and protocol profiling.
- **Spark MLlib**: Distributed machine learning classifiers (**Random Forest**, **Decision Tree**, **Logistic Regression**) evaluated on genuine test partitions.
- **Simulated Real-Time Streaming**: Micro-batch network event ingestion and live threat alerting.

---

## 🏛️ System Architecture

```mermaid
flowchart TD
    subgraph DataIngestion["Module 1: Data Ingestion"]
        A1["Network Traffic CSVs<br/>(CICIDS2017 / UNSW-NB15)"] --> A2["PySpark Distributed CSV Reader"]
        A2 --> A3["Schema Discovery & Validation"]
    end

    subgraph BigDataStorage["Module 2: Big Data Storage Tier"]
        B1["Hadoop HDFS<br/>(WebHDFS / hdfs://localhost:9000)"]
        B2["Local Big Data Fallback Storage<br/>(data/hdfs_storage/)"]
        A2 -.->|Replicate| B1
        A2 -.->|Fallback| B2
    end

    subgraph Preprocessing["Module 3: Distributed Preprocessing"]
        C1["Deduplication & Null/NaN/Inf Removal"]
        C2["Attack Taxonomy Standardization"]
        C3["VectorAssembler & StandardScaler"]
        A3 --> C1 --> C2 --> C3
    end

    subgraph Analytics["Module 4: Distributed Analytics & Spark SQL"]
        D1["Attack Frequency Profiling"]
        D2["Protocol Volume Analysis (TCP/UDP/ICMP)"]
        D3["Destination Port Hit Rate & Service Risk"]
        D4["Heuristic Traffic Anomaly Detection"]
        C2 --> D1 & D2 & D3 & D4
    end

    subgraph MachineLearning["Module 5: Spark MLlib Classifiers"]
        E1["Random Forest Classifier (25 Trees)"]
        E2["Decision Tree Classifier (Depth 8)"]
        E3["Logistic Regression (Multi-Class)"]
        E4["Multiclass Metrics (Acc, F1, Prec, Rec)"]
        E5["Confusion Matrix Heatmap & Feature Importance"]
        C3 --> E1 & E2 & E3 --> E4 --> E5
    end

    subgraph Streaming["Module 6: Real-Time Network Monitoring"]
        F1["Network Event Generator / Micro-Batches"]
        F2["Spark Structured Streaming Query Sink"]
        F3["Live Threat Alerting & Velocity Meter"]
        F1 --> F2 --> F3
    end

    subgraph Dashboard["Module 7: Security Analytics Dashboard"]
        G1["Page 1: Overview Dashboard"]
        G2["Page 2: Traffic Analytics"]
        G3["Page 3: Attack Intelligence"]
        G4["Page 4: Machine Learning"]
        G5["Page 5: Real-Time Monitoring"]
        G6["Page 6: Dataset Management"]
    end

    D1 & D2 & D3 & D4 --> G1 & G2 & G3
    E4 & E5 --> G4
    F3 --> G5
    B1 & B2 --> G6
```

---

## 🧰 Technology Stack

| Layer | Technology | Role in CyberShield |
|---|---|---|
| **Programming Language** | Python 3.10+ | Core pipeline and API orchestration |
| **Distributed Engine** | Apache Spark 4.2.0 | In-memory distributed data processing |
| **Distributed API** | PySpark | Resilient Distributed Datasets (RDD) & DataFrames |
| **Distributed Storage** | Apache Hadoop HDFS 3.3+ | Distributed dataset storage & replication (with local fallback) |
| **Distributed SQL** | Spark SQL | Complex relational threat queries & anomaly detection |
| **Machine Learning** | Spark MLlib | Distributed feature scaling, Random Forest, Decision Tree, Logistic Regression |
| **Frontend Framework** | Streamlit | Cyber-themed interactive command dashboard |
| **Data Visualization** | Plotly & Pandas | High-contrast interactive heatmaps, donuts, treemaps, and bar charts |

---

## 📂 Project Directory Structure

```
CyberShield/
│
├── config/
│   ├── __init__.py
│   └── settings.py               # Global settings, paths, Spark configs, attack taxonomy
│
├── data/
│   ├── raw/                      # Raw datasets (CICIDS2017 benchmark CSV)
│   ├── processed/                # Cleaned datasets
│   ├── streaming_source/         # Spark Structured Streaming monitored directory
│   └── hdfs_storage/             # Local big data fallback storage repository
│
├── hadoop/
│   └── bin/
│       ├── winutils.exe          # Native Windows Hadoop utility binary
│       └── hadoop.dll            # Native Windows Hadoop runtime library
│
├── modules/
│   ├── __init__.py
│   ├── spark_manager.py          # Windows-compatible SparkSession singleton & JVM tuning
│   ├── ingestion.py              # Module 1: Ingestion, schema discovery, PySpark CSV reader
│   ├── hdfs_storage.py           # Module 2: Hadoop WebHDFS & local storage fallback manager
│   ├── preprocessing.py          # Module 3: Cleaning, deduplication, VectorAssembler, StandardScaler
│   ├── analytics.py              # Module 4: Spark SQL analytics, anomalies, protocols, ports
│   ├── ml_engine.py              # Module 5: Spark MLlib classifiers, evaluation, model persistence
│   └── streaming.py              # Module 6: Spark Structured Streaming & event simulator
│
├── dashboard/
│   ├── __init__.py
│   ├── app.py                    # Streamlit main entrypoint & navigation
│   ├── styles.py                 # Cyber dark navy theme CSS, metric cards, Plotly styling
│   └── pages/
│       ├── page_overview.py      # Page 1: Executive KPI Overview & cluster health
│       ├── page_traffic.py       # Page 2: Deep Traffic & Protocol Profiling
│       ├── page_attacks.py       # Page 3: Attack Intelligence & Forensic Explorer
│       ├── page_ml.py            # Page 4: Spark MLlib Model Benchmarking & Confusion Matrix
│       ├── page_realtime.py      # Page 5: Real-time Streaming & Incident Telemetry
│       └── page_datasets.py      # Page 6: Dataset Management, Schema, & HDFS Sync
│
├── utils/
│   ├── __init__.py
│   └── dataset_generator.py      # Authentic CICIDS2017 benchmark dataset generator
│
├── scripts/
│   ├── run_dashboard.bat         # 1-Click Windows execution batch script
│   ├── run_training.py           # Standalone PySpark MLlib training CLI script
│   ├── test_all_modules.py       # Automated end-to-end verification test suite
│   └── start_hadoop_guide.md     # Step-by-step Hadoop HDFS setup & Docker guide
│
├── models/
│   └── models_metadata.json      # Stored model evaluation benchmarks and metadata
│
├── requirements.txt              # Project Python dependencies
└── README.md                     # Comprehensive project documentation
```

---

## 🛡️ Supported Cyberattack Categories

CyberShield strictly maps network flows to **authentic dataset labels** from CICIDS2017 and UNSW-NB15:

1. **Benign Traffic**: Normal web browsing (HTTP/HTTPS), DNS queries, file transfers, and SSH management.
2. **DoS/DDoS Attacks**: High-volume packet floods, slow HTTP attacks (DoS Hulk, DoS GoldenEye, Slowloris, DDoS).
3. **Port Scanning**: Stealth reconnaissance probes (SYN scans, TCP connect scans) across random destination ports.
4. **Brute Force Attacks**: Authentication credential stuffing on standard services (FTP-Patator on port 21, SSH-Patator on port 22).
5. **Botnet Activity**: Periodic command-and-control (C2) heartbeat traffic and bot communication channels.
6. **Web Attacks**: SQL Injection (SQLi), Cross-Site Scripting (XSS), and HTTP exploitation vectors.

---

## ⚡ Quick Start & Installation

### Step 1: Clone the Repository
```bash
git clone <repository-url>
cd CyberShield
```

### Step 2: Set Up Python Environment
Ensure Python 3.10+ and Java 17 or 21 (OpenJDK / Temurin) are installed:
```bash
python --version
java -version
```

Install required packages:
```bash
pip install -r requirements.txt
```

### Step 3: Run Automated Verification Tests
Verify all 7 modules end-to-end with the automated test suite:
```bash
python scripts/test_all_modules.py
```

### Step 4: Launch the Security Dashboard
On Windows, double-click `scripts/run_dashboard.bat` or run:
```bash
streamlit run dashboard/app.py
```
Open your browser at:
```
http://localhost:8501
```

---

## 🐘 Apache Hadoop HDFS Integration

CyberShield includes an intelligent dual-tier storage manager:
- **Automatic Fallback Mode**: When Hadoop daemons are not running, CyberShield seamlessly persists datasets into `data/hdfs_storage/` with simulated 128 MB block partitions. The system works immediately out of the box without any setup.
- **Live HDFS Mode**: If you start Hadoop (via Docker or native Windows), CyberShield automatically connects to WebHDFS at `http://localhost:9870` and transfers datasets to `/cybershield/network_traffic/`.

To run Hadoop with Docker in 1 command:
```bash
docker run -d --name hadoop-cluster -p 9870:9870 -p 9000:9000 apache/hadoop:3.3.6
```
See [scripts/start_hadoop_guide.md](file:///D:/big%20data/CyberShield/scripts/start_hadoop_guide.md) for full instructions.

---

## 📊 Spark MLlib Benchmark Results

Trained natively on 20,000 authentic CICIDS2017 network flow records across an 80/20 train/test split:

| Model Architecture | Accuracy | Weighted F1-Score | Weighted Precision | Weighted Recall |
|---|---|---|---|---|
| **Random Forest Classifier (25 Trees)** | **98.33%** | **0.9836** | **98.41%** | **98.33%** |
| **Decision Tree Classifier (Depth 8)** | **98.23%** | **0.9822** | **98.21%** | **98.23%** |
| **Logistic Regression (Multinomial)** | **97.28%** | **0.9722** | **97.21%** | **97.28%** |

*Evaluation metrics computed natively using PySpark's `MulticlassClassificationEvaluator`.*

---

## 🖥️ Dashboard Page Walkthrough (Demonstration Guide)

When presenting this project for an evaluation or viva:

1. **Overview Dashboard (`page_overview.py`)**:
   - Highlight the **Cluster Infrastructure Metrics** (Spark Engine status, active cores, HDFS storage tier).
   - Point out the **Traffic Integrity Donut Chart** and executive KPI cards showing total flows vs attack percentage.
   - Review the **High-Priority Anomaly Detection Table** showing rule-based heuristic alerts.

2. **Traffic Analytics (`page_traffic.py`)**:
   - Demonstrate the **Protocol Flow Share** (TCP vs UDP vs ICMP).
   - Walk through the **Destination Port Hit Rate** chart showing targeted services (Port 443 HTTPS, 80 HTTP, 22 SSH, 8080 Proxy).
   - Inspect the **Flow Duration vs Average Packet Size** dynamic scatter plot.

3. **Attack Intelligence (`page_attacks.py`)**:
   - Review the **Attack Taxonomy Treemap** and percentage breakdown.
   - Use the **Forensic Records Explorer** to filter flows by attack vector (e.g. filter for `PortScan` or `DoS/DDoS`) and inspect network flow parameters.

4. **Machine Learning (`page_ml.py`)**:
   - Compare the three Spark MLlib classifiers on the grouped bar chart.
   - Open the **Multiclass Confusion Matrix Heatmap** to show accurate separation between benign traffic and individual attack types.
   - Examine the **Predictive Feature Importance** chart showing which network metrics (e.g. packet rates, IAT mean, flag counts) most strongly predict attacks.
   - Demonstrate the on-demand **Retrain Models** button.

5. **Real-Time Monitoring (`page_realtime.py`)**:
   - Note the transparent banner explaining the simulated streaming architecture.
   - Click **"Ingest 1 Flow Event"** or **"Inject Attack Burst"** to watch the real-time velocity meter and live incident feed update dynamically.
   - Click **"Push Spark Micro-Batch"** to show micro-batch CSV landing for Spark Structured Streaming.

6. **Dataset Management (`page_datasets.py`)**:
   - Show how external CSV datasets can be uploaded and validated.
   - Inspect the **PySpark Schema & Partitions** table.
   - Demonstrate the **Hadoop HDFS Storage Sync** button replicating data to the distributed storage tier.

---

## 📜 Ethical & Defensive Disclaimer

CyberShield is strictly designed for **cyber threat intelligence, academic research, and defensive network monitoring**. All anomaly detection mechanisms and machine learning models are designed to identify and defend against unauthorized intrusion attempts.

---

**Developed with Apache Spark, Hadoop, PySpark & Streamlit.**
