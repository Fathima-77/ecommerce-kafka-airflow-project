# Real-Time E-commerce Order Data Pipeline Using Apache Kafka and Apache Airflow

A small, beginner-friendly Data Engineering project.

- **Apache Kafka** (with ZooKeeper) receives a stream of e-commerce order events.
- A **Python consumer** saves those events into a JSON Lines file.
- **Apache Airflow 3.x** runs a DAG that validates and cleans the orders, removes bad records, and produces a sales summary.

---

## 1. Architecture

```
 +----------------+      +--------------------------------+      +----------------+
 |  producer.py   | ---> |  Kafka broker  (topic: orders) | ---> |  consumer.py   |
 |  makes 20      |      |  ZooKeeper manages the broker  |      |  reads events  |
 |  fake orders   |      +--------------------------------+      +-------+--------+
 +----------------+                                                      |
                                                                         v
                                                          data/orders.jsonl   (raw)
                                                                         |
          +------------------------ Airflow DAG: ecommerce_pipeline -----+---------+
          |                                                                        |
          |   read_orders  --->  validate_and_clean  --->  generate_summary        |
          |   (check file)       (drop bad + dupes)        (sales numbers)         |
          +------------------------------------------------------------------------+
                                       |                           |
                                       v                           v
                         data/cleaned_orders.jsonl        data/sales_summary.json
                         data/rejected_orders.jsonl
```

## 2. Workflow

| Step | What happens | File |
|------|--------------|------|
| 1 | Python creates 20 sample orders (5 are broken on purpose) | `kafka/producer.py` |
| 2 | The producer sends each order to Kafka topic `orders` | `kafka/producer.py` |
| 3 | Kafka stores the events in the topic | (Kafka broker) |
| 4 | The consumer reads the topic and writes `data/orders.jsonl` | `kafka/consumer.py` |
| 5 | Airflow task `read_orders` checks the raw file | `dags/ecommerce_pipeline.py` |
| 6 | Airflow task `validate_and_clean` removes invalid and duplicate orders | `dags/ecommerce_pipeline.py` |
| 7 | Airflow task `generate_summary` writes the sales summary | `dags/ecommerce_pipeline.py` |

**Validation rules** (an order is rejected if any rule fails):

- every field must be present and not empty: `order_id, customer_id, product, quantity, price, payment_method, order_time`
- `quantity` must be a whole number greater than 0
- `price` must be a number greater than 0
- `order_id` must be unique (the first one is kept, later copies are rejected)

## 3. Project structure

```
ecommerce-kafka-airflow/
├── kafka/
│   ├── producer.py            # sends order events to Kafka
│   └── consumer.py            # reads events, saves data/orders.jsonl
├── dags/
│   └── ecommerce_pipeline.py  # the Airflow DAG (3 tasks)
├── data/                      # pipeline output goes here (ignored by git)
│   └── .gitkeep
├── sample_data/               # example input and expected output
│   ├── orders.jsonl
│   ├── cleaned_orders.jsonl
│   ├── rejected_orders.jsonl
│   └── sales_summary.json
├── airflow_env.sh             # sets Airflow environment variables
├── requirements.txt
├── .gitignore
└── README.md
```

> The `kafka/` folder has the same name as the `kafka-python` library. Run the scripts exactly as
> shown (`python kafka/producer.py`) and do **not** add an `__init__.py` to this folder.

---

## 4. Installation (Ubuntu on WSL)

Keep the project in your Linux home folder (for example `~/ecommerce-kafka-airflow`), **not** under `/mnt/c/...`. It is much faster and avoids permission problems.

### 4.1 Install system packages

```bash
sudo apt update
sudo apt install -y openjdk-17-jre-headless python3-venv python3-pip curl
java -version
python3 --version        # Airflow 3.0.6 supports Python 3.9 to 3.12
```

### 4.2 Download Kafka (ZooKeeper mode)

Kafka 3.9.0 is used because it is the last Kafka line that still runs with ZooKeeper.

```bash
cd ~
curl -O https://archive.apache.org/dist/kafka/3.9.0/kafka_2.13-3.9.0.tgz
tar -xzf kafka_2.13-3.9.0.tgz
```

Kafka now lives in `~/kafka_2.13-3.9.0`. (Below it is written as `$KAFKA_HOME`; set it with the command shown in each terminal.)

### 4.3 Set up the project and Python packages

```bash
cd ~/ecommerce-kafka-airflow
python3 -m venv venv
source venv/bin/activate

PYTHON_VERSION="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install --upgrade pip
pip install -r requirements.txt \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.0.6/constraints-${PYTHON_VERSION}.txt"
```

The `--constraint` file is Airflow's official list of tested package versions. **Do not skip it**: without it, pip can install package versions that are too new, and Airflow tasks fail to start.

Check the install:

```bash
airflow version          # should print 3.0.6
python -c "import kafka; print(kafka.__version__)"    # should print 2.2.15
```

---

## 5. Execution steps

You need several terminals. Open them as separate Ubuntu windows (or Windows Terminal tabs).

### Terminal 1: start ZooKeeper

```bash
export KAFKA_HOME=~/kafka_2.13-3.9.0
cd $KAFKA_HOME
bin/zookeeper-server-start.sh config/zookeeper.properties
```

Leave it running. Wait until you see `binding to port 0.0.0.0/0.0.0.0:2181`.

### Terminal 2: start Kafka

```bash
export KAFKA_HOME=~/kafka_2.13-3.9.0
cd $KAFKA_HOME
bin/kafka-server-start.sh config/server.properties
```

Leave it running. Wait until you see `[KafkaServer id=0] started`.

### Terminal 3: create the topic, run producer and consumer

```bash
export KAFKA_HOME=~/kafka_2.13-3.9.0
cd ~/ecommerce-kafka-airflow
source venv/bin/activate

# Create the topic named "orders"
$KAFKA_HOME/bin/kafka-topics.sh --create --topic orders \
  --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1

# Check that it exists
$KAFKA_HOME/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Send the 20 order events
python kafka/producer.py

# Receive them and save data/orders.jsonl (stops itself after 10 seconds of silence)
python kafka/consumer.py

# Check the raw file (should print 20)
wc -l data/orders.jsonl
```

### Terminal 4: initialize and start Airflow

```bash
cd ~/ecommerce-kafka-airflow
source venv/bin/activate
source airflow_env.sh

airflow db migrate        # creates the Airflow database
airflow standalone        # starts API server, scheduler, DAG processor
```

Leave it running. Near the top of the output Airflow prints a line like
`Simple auth manager | Password for user 'admin': xxxxxxxx`. That is your login password.
(It is also saved in `~/airflow-ecommerce/simple_auth_manager_passwords.json.generated`.)

Open <http://localhost:8080> in your Windows browser and log in as `admin`.

### Terminal 5: trigger the DAG

```bash
cd ~/ecommerce-kafka-airflow
source venv/bin/activate
source airflow_env.sh

# Wait until the DAG appears in this list (can take up to about 30 seconds)
airflow dags list

# New DAGs start paused, so unpause, then trigger
airflow dags unpause ecommerce_pipeline
airflow dags trigger ecommerce_pipeline

# Check the run (repeat until the state column says "success")
airflow dags list-runs ecommerce_pipeline
```

You can also trigger it in the browser: **Dags → ecommerce_pipeline → Trigger**.
If the DAG does not appear, run `airflow dags list-import-errors`.

### Verify the final output

```bash
cd ~/ecommerce-kafka-airflow
ls data
cat data/sales_summary.json
head -3 data/cleaned_orders.jsonl
head -2 data/rejected_orders.jsonl
wc -l data/*.jsonl
```

### Run it again from scratch

The topic keeps its messages. If you run the producer a second time, the topic holds 40 events and the duplicates get rejected by the DAG. To start clean, delete and recreate the topic first:

```bash
$KAFKA_HOME/bin/kafka-topics.sh --delete --topic orders --bootstrap-server localhost:9092
$KAFKA_HOME/bin/kafka-topics.sh --create --topic orders --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

### Stop everything

Press `Ctrl+C` in Terminals 4, 2 and 1 (in that order).

---

## 6. Expected results

> The Kafka/ZooKeeper terminal lines and the consumer's `partition/offset` lines below are what Kafka normally prints. They were **not captured from a live Kafka run** (see section 8).
> The sample files in `sample_data/` and the DAG results were produced by really running the DAG code in Airflow 3.0.6.

**ZooKeeper (Terminal 1)** ends with something like:

```
INFO binding to port 0.0.0.0/0.0.0.0:2181 (org.apache.zookeeper.server.NIOServerCnxnFactory)
```

**Kafka (Terminal 2)** ends with something like:

```
INFO [KafkaServer id=0] started (kafka.server.KafkaServer)
```

**Create topic:**

```
Created topic orders.
```

**Producer:** (order IDs, products and prices are fixed by the random seed)

```
Sent: ORD0001 | C001 | Monitor | qty=1 | price=12000.0
Sent: ORD0002 | C002 | Smartphone | qty=1 | price=20000.0
Sent: ORD0003 | C006 | Monitor | qty=3 | price=12000.0
Sent: ORD0004 | C004 | Mouse | qty=-2 | price=500.0
...
Sent: ORD0003 | C003 | Smartphone | qty=2 | price=20000.0
Sent: ORD0020 | C003 | Monitor | qty=3 | price=12000.0

Done. 20 orders sent to topic 'orders'.
```

**Consumer:**

```
Listening to topic 'orders' ... (stops after 10s of silence)
Received: ORD0001 (partition=0, offset=0)
Received: ORD0002 (partition=0, offset=1)
...
Received: ORD0020 (partition=0, offset=19)

Done. 20 orders saved to /home/<you>/ecommerce-kafka-airflow/data/orders.jsonl
```

**Airflow DAG:** all three tasks (`read_orders`, `validate_and_clean`, `generate_summary`) finish with state `success`. The `validate_and_clean` task log shows:

```
REJECTED (quantity must be a whole number greater than 0): {'order_id': 'ORD0004', ...}
REJECTED (missing customer_id): {'order_id': 'ORD0008', ...}
REJECTED (price must be a number greater than 0): {'order_id': 'ORD0012', ...}
REJECTED (missing product): {'order_id': 'ORD0016', ...}
REJECTED (duplicate order_id): {'order_id': 'ORD0003', ...}
Raw: 20 | Valid: 15 | Rejected: 5
```

**Final `data/sales_summary.json`:** (only `generated_at` will differ in your run)

```json
{
  "generated_at": "2026-12-14T04:11:08+00:00",
  "total_orders_received": 20,
  "valid_orders": 15,
  "invalid_orders_removed": 5,
  "total_items_sold": 31,
  "total_revenue": 288300.0,
  "average_order_value": 19220.0,
  "revenue_by_product": {
    "Laptop": 110000.0,
    "Monitor": 84000.0,
    "Smartphone": 80000.0,
    "Headphones": 6000.0,
    "Mouse": 5500.0,
    "Keyboard": 1600.0,
    "Backpack": 1200.0
  },
  "orders_by_payment_method": {
    "Cash on Delivery": 2,
    "Credit Card": 1,
    "Debit Card": 5,
    "UPI": 7
  }
}
```

**Output files:**

| File | Contents | Lines |
|------|----------|-------|
| `data/orders.jsonl` | raw orders from Kafka | 20 |
| `data/cleaned_orders.jsonl` | valid, cleaned orders (with `total_amount`) | 15 |
| `data/rejected_orders.jsonl` | invalid orders plus the reason | 5 |
| `data/sales_summary.json` | sales numbers | - |

Order timestamps (`order_time`) are the time you run the producer, so they differ from the files in `sample_data/`. Everything else matches.

## 7. Troubleshooting

| Problem | Fix |
|---------|-----|
| `NoBrokersAvailable` when running producer/consumer | Kafka is not running yet. Check Terminal 2 shows `started`. |
| Kafka fails to start with a ZooKeeper connection error | Start ZooKeeper (Terminal 1) first. |
| `Address already in use` | An old ZooKeeper/Kafka is still running. Close old terminals, or run `pkill -f kafka` and try again. |
| Consumer saves 0 orders | Run `python kafka/producer.py` first, and make sure the topic `orders` exists. |
| DAG not listed | Wait about 30 seconds, then run `airflow dags list-import-errors`. Make sure you ran `source airflow_env.sh` in that terminal. |
| DAG task fails with `FileNotFoundError` | The consumer has not created `data/orders.jsonl` yet. Run it first. |
| Airflow tasks fail immediately with a validation error | You installed without `--constraint`. Recreate the venv and install again as in section 4.3. |

## 8. Testing status (please read)

What was actually run and checked while building this project (Airflow 3.0.6, Python 3.12, installed with the official constraints file):

- `producer.py` and `consumer.py` import correctly and start; without a broker they stop with `NoBrokersAvailable`, as expected.
- The producer's data-generation code was run and its output used as the DAG input.
- The DAG was parsed without import errors, run with `airflow dags test`, and also run through `airflow standalone` plus `airflow dags trigger`. It finished in state `success` and created `cleaned_orders.jsonl`, `rejected_orders.jsonl` and `sales_summary.json`. These results are the files in `sample_data/`.

What was **not** tested: a live **ZooKeeper + Kafka** broker. The environment this project was built in could not download Kafka, so the producer → topic → consumer path has not been run end to end by the author. The Kafka code uses only standard `kafka-python` calls, but if something does not work on your machine, check section 7 first.

## 9. Upload to GitHub

Create an empty repository on GitHub first (for example `ecommerce-kafka-airflow`, without a README), then:

```bash
cd ~/ecommerce-kafka-airflow
git init
git add .
git status                      # check that venv/ and data/*.jsonl are NOT listed
git commit -m "Add e-commerce Kafka and Airflow pipeline"
git branch -M main
git remote add origin https://github.com/<your-username>/ecommerce-kafka-airflow.git
git push -u origin main
```

If Git asks for a password, use a GitHub Personal Access Token instead of your account password.
