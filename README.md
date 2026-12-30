# Evaluating Packet Scheduling Latency

Implementation and recorded experimental observations associated with the IEEE CONIT 2025 paper **Evaluating Apache Airflow’s Packet Scheduling Latency for API-based Data**.

The project evaluates the timestamp difference between preparation of API-based messages and their Kafka creation timestamps in a containerised Airflow pipeline.

## Publication

Sairam B Subramaniam, N HarshivPranav, G A Arushni, and M Rhevathi. *Evaluating Apache Airflow’s Packet Scheduling Latency for API-based Data*. 2025 5th International Conference on Intelligent Technologies (CONIT), IEEE.

[Paper on IEEE Xplore](https://ieeexplore.ieee.org/document/11166977) · [DOI: 10.1109/CONIT65521.2025.11166977](https://doi.org/10.1109/CONIT65521.2025.11166977)

## Pipeline

```mermaid
flowchart LR
    A[Random User API] --> B[Airflow Python task]
    B --> C[Format record and attach initial timestamp]
    C --> D[Kafka producer]
    D --> E[Kafka topic]
    E --> F[Recorded offsets and creation timestamps]
    F --> G[Latency analysis]
    H[PostgreSQL] --- B
```

Docker Compose runs Airflow, Kafka, ZooKeeper, Schema Registry, Control Center and PostgreSQL. The original DAG has an hourly schedule; its running Python task fetches an API record every 60 seconds. The task's internal polling loop is distinct from Airflow's own DAG scheduling process.

## Measurement and recorded results

For each observed Kafka record, the original calculation subtracts the initial timestamp attached during Python record preparation from the Kafka message creation timestamp:

**L = T_final - T_initial**, in milliseconds.

| Recorded difference | Packets |
| ---: | ---: |
| 0 ms | 32 |
| 1 ms | 29 |
| 2 ms | 1 |
| **Mean** | **0.50 ms (62 packets)** |

![Recorded packet timestamp differences](results/latency_distribution.png)

The data file includes only the offsets and timestamp columns extracted from the 62 original observations. No API-generated user profiles or other message payloads are included. The analysis reproduces the original counts and mean from those timestamps. The older 59-record export is excluded because its Kafka timestamps were recorded at insufficient numeric precision.

## Reproducing the analysis

```bash
python -m pip install -r requirements.txt
python analysis/latency_analysis.py
```

This analysis uses the historical data in `data/packet_timestamps.csv`; it does not contact the API or start the pipeline.

## Running the local pipeline

Docker with Compose is required. Copy `.env.example` to `.env` and replace the three placeholder values with unique secrets. Use a URL-safe database password. Never commit the `.env` file.

For a new database, initialise the local Airflow installation, then start the services:

```bash
docker compose --profile init run --rm airflow-init
docker compose up -d
```

Open Airflow at http://localhost:8080 and enable the `user-automation` DAG. Kafka Control Center is available at http://localhost:9021. The first scheduled run follows the hourly DAG cadence; a manual run starts immediately when available. The task continuously polls while running, so only one active DAG run is allowed in this cleaned setup.

To stop the stack without deleting the database volume:

```bash
docker compose down
```

The original image versions are deliberately retained for historical context. They are intended for an isolated local demonstration, not a production deployment.

## Scope and limitations

The latency represents the difference between timestamps taken after the API response during formatting and when the producer creates the Kafka message. It excludes API retrieval, Kafka broker acknowledgement, consumption and the delay from the scheduled DAG run to task execution. It is therefore not full end-to-end streaming latency or a direct Airflow scheduler timing measurement. The millisecond resolution also means a displayed zero can conceal a sub-millisecond interval.

The experiment uses 62 observations from one recorded run, and no controlled comparison against other schedulers is included here. The measurement is reproduced from stored data, not a fresh end-to-end benchmark.

This repository was reorganised after publication. Changes include safe timestamp-data extraction, removal of unused Spark/Cassandra configuration, a minimal analysis environment, local environment-based credentials, a single active DAG run and a separate database initialisation service. The original measurement and recorded observations are unchanged.

All authors are credited above. Please cite the paper when referring to the research.
