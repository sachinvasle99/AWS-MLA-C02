# Section 3 – Data Transformation, Integrity, and Feature Engineering

**Parts in this section**
1. [Amazon EMR](#1-amazon-emr) — managed Hadoop/Spark clusters, node types, storage
2. [EMR Serverless & EMR on EKS](#2-emr-serverless--emr-on-eks) — automatic capacity, lifecycle, Kubernetes
3. [Hadoop and Apache Spark](#3-hadoop-and-apache-spark) — HDFS/YARN/MapReduce, Spark components, **MLlib**
4. [Feature Engineering & the Curse of Dimensionality](#4-feature-engineering--the-curse-of-dimensionality) — what features are, why fewer is better, PCA & K-Means
5. [TF-IDF and N-grams](#5-tf-idf-and-n-grams) — term relevance, the TF-IDF matrix, unigrams/bigrams, Spark on EMR
6. [Lab — TF-IDF on EMR Studio with PySpark](#6-lab--tf-idf-on-emr-studio-with-pyspark) — EMR Studio hierarchy, the Spark ML pipeline, cleanup
7. [Imputing Missing Data](#7-imputing-missing-data) — mean replacement, dropping, KNN, deep learning, **MICE**
8. [Handling Unbalanced Data](#8-handling-unbalanced-data) — oversampling, undersampling, **SMOTE**, threshold tuning
9. [Handling Outliers](#9-handling-outliers) — variance, standard deviation, IQR, **Random Cut Forest**
10. [Binning, Transforming, Encoding, Scaling, Shuffling](#10-binning-transforming-encoding-scaling-shuffling) — the rest of the feature-engineering toolkit
11. [Tokenization & Text Preprocessing for AI](#11-tokenization--text-preprocessing-for-ai) — tokens vs words, embeddings, token cost, Data Wrangler

> These notes cover only the lectures I didn't already know, so the part numbers are mine, not the course's lecture numbers.
> Related reference files: [01-data-preparation.md](01-data-preparation.md), [02-feature-engineering.md](02-feature-engineering.md)

---
---

# 1. Amazon EMR

**EMR = Elastic MapReduce.**

> ⚠️ **The name is misleading.** MapReduce itself is largely **obsolete**, and EMR is far more than a Hadoop cluster. What you actually use are the technologies built **on top of** Hadoop.

## 1.1 What EMR is

> **A managed Hadoop framework running on EC2 instances.**

**Comes pre-installed (the parts you really use):**

| Framework | What it's for |
|---|---|
| **Spark** | The main one — fast distributed processing |
| **HBase** | NoSQL database on Hadoop |
| **Presto** | Distributed SQL queries |
| **Flink** | Stream processing |
| **Hive** | SQL-like queries over Hadoop data |
| Hadoop + MapReduce | The base layer |

**EMR Notebook** — like a Jupyter notebook that runs on your EMR cluster, with several AWS integration points.

## 1.2 ⭐ Why EMR matters for machine learning

> If you have a **massive dataset** that needs preparing, normalising or scaling **before** it goes into your algorithms, EMR **distributes that processing across an entire cluster of computers**.

For truly large datasets, one machine isn't enough — you need a cluster to prepare data **in parallel** before training. That's EMR's role in an ML pipeline.

---

## 1.3 Cluster anatomy — the three node types

A **cluster** is a collection of EC2 instances. Each instance is a **node**, and each node has a **node type** (its role).

```
            ┌─────────────────────────────────────┐
            │   MASTER NODE (aka leader node)     │
            │   coordinates everything            │
            │   • distributes data and tasks      │
            │   • tracks task status              │
            │   • monitors cluster health         │
            └──────────────┬──────────────────────┘
                           │
          ┌────────────────┴────────────────┐
          ▼                                 ▼
  ┌─────────────────┐              ┌──────────────────┐
  │  CORE NODES     │              │  TASK NODES      │
  │  run tasks      │              │  run tasks ONLY  │
  │  + store data   │              │  NO HDFS storage │
  │    on HDFS      │              │  OPTIONAL        │
  └─────────────────┘              └──────────────────┘
```

| Node type | Runs tasks? | Stores data on HDFS? | Required? |
|---|---|---|---|
| **Master / Leader** | Coordinates | — | ✅ **Every cluster has one** |
| **Core** | ✅ | ✅ | ✅ At least one in a **multi-node** cluster |
| **Task** | ✅ | ❌ | ❌ **Optional** |

**Master node:** every cluster has exactly one. You can even run a **single-node cluster** (master only) if the work fits on one machine.

**Core nodes:** run tasks **and** store data on **HDFS**.

**Task nodes:** run tasks but **store nothing**.

### 🔑 Why task nodes matter — the Spot instance trick

Because task nodes **don't touch HDFS**, no permanent cluster data lives on them. So you can **add and remove them freely** without affecting storage.

> **That makes task nodes a perfect fit for Spot instances.** Add them for a sudden heavy one-off job, remove them afterwards, and the cluster carries on happily.

This is a classic **cost-optimisation** answer: *"use Spot instances for task nodes."*

---

## 1.4 Transient vs long-running clusters

| | **Transient cluster** | **Long-running cluster** |
|---|---|---|
| Lifecycle | **Auto-terminates** once all defined steps finish | Runs until you **manually terminate** it |
| Use when | You have a **predefined, repeatable sequence** | **Ad-hoc queries**, experimenting with datasets |
| Why | **Saves money** — you don't pay for an idle cluster | You don't know upfront what you want to do |

**Typical transient cluster steps:**
```
load input data → process it → store the output → shut down the cluster
```

**How you submit work** (either style):
- **Connect directly to the master node** via EC2 and run jobs from the terminal
- **Submit ordered steps** through the AWS console

---

## 1.5 AWS integration points

| Service | Role |
|---|---|
| **EC2** | The underlying instances that make up the nodes |
| **VPC** | Run the cluster inside a virtual network |
| **S3** | Store input and output data **instead of HDFS** |
| **CloudWatch** | Monitor cluster performance, set alarms on individual nodes |
| **IAM** | Permissions to the cluster |
| **CloudTrail** | Audit trail of requests made to cluster services |
| **AWS Data Pipeline** | Schedule and start clusters that run predefined steps |

---

## 1.6 ⭐ Storage on EMR

### HDFS — Hadoop Distributed File System (the default)

- **Distributed and scalable**; spreads data **across every instance** in the cluster
- Stores **multiple copies on different instances**, so no data is lost if one instance fails
- Every file is stored as **blocks**, distributed across the cluster
- **Default block size: 128 MB**

| ✅ Advantage | ❌ Disadvantage |
|---|---|
| **Much faster** — data is local to the nodes doing the processing, no network round-trip | **Ephemeral** — when you terminate the cluster, **the data goes with it** |

> **Hadoop's clever bit:** it tries to run the code that processes a piece of data **on the same node where that data is stored**. That locality is why HDFS performs so well.

### EMRFS — using S3 as if it were HDFS

> 🔑 **The key point about EMR storage: you can use S3 in place of HDFS.**

**EMRFS** lets you access **S3 as though it were an HDFS file system** — and it's still fast.

- Data **survives cluster termination** (that's the whole point)
- Optional **consistent view** for S3 consistency, which can use **DynamoDB** to track consistency

### The other two options

| Storage | Use |
|---|---|
| **Local file system** | Ephemeral, **not distributed** — useful on the master node for staging data |
| **EBS for HDFS** | HDFS can be backed by **Elastic Block Store** |

### Storage summary

| | **HDFS** | **EMRFS (S3)** |
|---|---|---|
| Speed | **Faster** (data local to compute) | Fast, but over the network |
| Survives cluster termination | ❌ **No** | ✅ **Yes** |
| Block size | 128 MB default | — |

---

## 1.7 Cost and resizing

| Aspect | Detail |
|---|---|
| **Billing** | **Per hour**, plus the underlying **EC2 charges** |
| **Core node failure** | EMR **automatically provisions a new node** — you don't manage it |
| **Task nodes** | **Add and remove on the fly**, ideal for **Spot instances** |
| **Core nodes** | Can be **resized on a running cluster** (useful for capacity planning) |

---

---
---

# 2. EMR Serverless & EMR on EKS

# Part A — EMR Serverless

## 2.1 The idea

Same as EMR, with **one step removed: you no longer define how much capacity you need.**

> **EMR Serverless figures out how many nodes the cluster needs, automatically.**

### 🔑 The real problem it solves

In Apache Spark, guessing capacity is genuinely painful:

```
Guess too small  →  job runs out of memory  →  FAILS HALFWAY THROUGH
                 →  you've wasted time and money
                 →  and there's no good way to predict the right size upfront
```

> **That's the pain point.** EMR Serverless provisions the capacity your job needs so you can **focus on the script instead of the sizing**.

## 2.2 How you use it

1. **Choose your EMR release and runtime** — Spark, Hive, or Presto (same as normal EMR)
2. **Submit queries and scripts via job run requests** — you don't log into a master node
3. Everything references **S3**: your script lives in S3, your data lives in S3, your output goes to S3

```
   Your script in S3  ──►  EMR Serverless  ──►  output + logs back to S3
                             (works out the
                              capacity itself)
```

## 2.3 ⚠️ It's not "serverless" the way Lambda is

> Under the hood you're still running **Spark / Hive / Presto**, and those technologies **assume you know something about worker nodes and drivers**.

If you want to tune Spark at that level, you still configure executor cores, driver cores, memory, etc.

**What actually changes:**

| You still control | You no longer know/manage |
|---|---|
| Executor and driver configuration | **How many** nodes there are |
| Spark submit parameters | **Where** they're running |

## 2.4 Setting it up

| Step | Detail |
|---|---|
| **1. IAM user** | Interacts with EMR Serverless via the **AWS CLI** |
| **2. Job execution role** | An IAM role **for the job itself**, granting access to: EMR Serverless, your **scripts and data in S3**, **Glue** (for Spark SQL metadata), and any **KMS keys** |
| **3. Create the application** | Choose Spark, Hive, etc. |
| **4. Submit the job** | Via an EMR job request pointing to your script |

> 📅 **Dated detail:** the lecture says **CLI only** — no console or SDK support. The instructor expected that to change, and it has. Don't treat "CLI only" as a current fact.

### Example command structure

```bash
aws emr-serverless start-job-run \
  --application-id <id> \
  --execution-role-arn <role> \
  --job-driver '{
      "sparkSubmit": {
        "entryPoint": "s3://.../my-script.py",
        "entryPointArguments": ["s3://.../output"],
        "sparkSubmitParameters": "--conf spark.executor.cores=4 ..."
      }
  }' \
  --configuration-overrides '{ ... CloudWatch logs → S3 path ... }'
```

Note what's in there: **entry point** (the script), **arguments** (e.g. where to write output), **Spark submit parameters** (executor cores, driver cores — you're *still* sizing processes), and **configuration overrides** (e.g. send CloudWatch logs to an S3 path).

## 2.5 ⭐ Application lifecycle — and the billing trap

```
   CREATE application ──► (fails) ──► auto-terminates
          │
          ▼
      CREATED ──────────► TERMINATE (optional, straight away)
          │
          ▼
       START ──► RUNNING ──► succeeds ──┐
          ▲                  fails    ──┤
          │                             ▼
          └──── run again ◄──────── STOPPED ──► TERMINATE/DELETE
```

**None of this is automatic.** You must explicitly call: `create application`, `start application`, `stop application`, and **`delete application`** when finished.

> 🚨 **The trap the instructor stresses:** students assume EMR Serverless means you can't forget to shut things down. **Wrong.**
>
> **If you forget to delete the application, you are STILL BILLED — even while it sits idle doing nothing.**
>
> EMR Serverless manages *capacity* for you. It does **not** manage your *resources* for you.

*(Practical note for your own AWS account: treat this exactly like a normal EMR cluster — delete the application when you're done.)*

## 2.6 Pre-initialized capacity

You can give EMR Serverless a **starting hint** instead of letting it start from nothing.

```
initialCapacity:
   DRIVER   →  5 drivers,  with set vCPU + memory each
   EXECUTOR →  50 executors, 4 vCPUs and 8 GB each

maximumCapacity:
   400 vCPUs max, 1 TB memory max      ← the safety net
```

| Setting | Why |
|---|---|
| **Pre-initialized / initial capacity** | For a demanding job, start with enough capacity out of the gate so it runs smoothly instead of ramping up from zero |
| **Maximum capacity** | A **safeguard** — stops a runaway job consuming unlimited resources (and unlimited money) |

**Even with pre-initialized capacity, EMR Serverless still adapts:** it analyses the resources actually needed, schedules workers when required, and releases them when not.

### 🔑 The Spark 10% overhead rule

> **Spark adds a 10% overhead to any memory requested for drivers and executors.**
> So **request at least 10% more memory than your job actually needs.**

The instructor explicitly flags this as the kind of detail that could appear on the exam.

## 2.7 Region and AZ scope

Runs **within a single region**, across **multiple availability zones**.

## 2.8 Security

Essentially the same as EMR:

| Area | Protection |
|---|---|
| **At rest (S3 via EMRFS)** | Server-side or client-side encryption, **SSE-KMS** etc. |
| **In transit — EMR nodes ↔ S3** | **TLS** |
| **Ephemeral local disks on nodes** | Encrypted |
| **Driver ↔ executor communication** | **Encrypted automatically** |
| **Glue Metastore ↔ EMR (Hive)** | Encrypted in transit with **TLS** |

> 📌 Documentation note worth remembering: you can **force HTTPS on in-transit traffic to S3** using the **`aws:SecureTransport` policy condition**.

---

# Part B — EMR on EKS

> **Run EMR (particularly Spark) inside Amazon EKS — Elastic Kubernetes Service.**

**What it gives you:** submit a Spark job on EKS **without provisioning clusters for it**, with all the fully-managed benefits of EMR.

```
┌──────────────── EKS CLUSTER ────────────────┐
│                                             │
│  [ Spark app  ]  [ Analytics app ]          │
│  (via EMR on     (something else            │
│   EKS)            entirely)                 │
│                                             │
│  [ Spark v3.x ]  [ Spark v2.x ]  ← different│
│                                    versions │
│        resources SHARED via Kubernetes      │
└─────────────────────────────────────────────┘
```

## 2.9 Why use it

| Benefit | Detail |
|---|---|
| **Share resources** | Spark runs alongside your **other Kubernetes applications** — better hardware utilisation, **ultimately saves money** |
| **Multiple Spark versions** | Different versions can run side by side |
| **Fully managed** | You don't set up your own Spark application inside EKS — EMR automates it |
| **Kubernetes benefits** | Everything K8s gives you, instead of a standalone EMR cluster |

## 2.10 What AWS does for you

With a few clicks: choose your **Apache Spark version**, deploy an EMR workload to EKS, and EMR will:
1. **Package the workload into a container**
2. Provide **pre-built connectors** for integrating with other AWS services
3. **Deploy the container** on the EKS cluster
4. **Manage scaling, logging and monitoring** of that workload

---
---

# 3. Hadoop and Apache Spark

# Part A — What Hadoop actually is

Hadoop is **three modules sitting on a common foundation**. Everything else on an EMR cluster builds on top of these.

```
        ┌─────────────────────────────────────────┐
        │   MapReduce   │   Spark   │   Hive ...  │  ← processing frameworks
        ├─────────────────────────────────────────┤
        │          YARN (resource negotiator)     │  ← decides who gets resources
        ├─────────────────────────────────────────┤
        │          HDFS (distributed file system) │  ← where data lives
        ├─────────────────────────────────────────┤
        │     Hadoop Core / Hadoop Common         │  ← libraries & utilities
        └─────────────────────────────────────────┘
```

## 3.1 The four layers

| Layer | What it does |
|---|---|
| **Hadoop Core / Common** | The **libraries and utilities** everything else runs on — filesystem and OS abstraction, Java archives and startup scripts |
| **HDFS** | The **distributed, scalable file system** |
| **YARN** | **Yet Another Resource Negotiator** — manages cluster resources |
| **MapReduce** | The original processing framework |

### HDFS (recap from Part 1, with the new detail)
- Distributes data **across the instances** in the cluster
- Stores **multiple copies on different instances** so nothing is lost if one instance fails
- **Lost when the cluster terminates**
- **Good for:** caching **intermediate results** during MapReduce processing, and workloads with **significant random I/O**

### YARN — the piece that changed everything
> Introduced in **Hadoop 2.0** to **centrally manage cluster resources for multiple data processing frameworks**.

🔑 **Why YARN matters:** it's what lets you run **something other than MapReduce** on a Hadoop cluster — which is exactly how Spark can sit on top of Hadoop.

### MapReduce
> A framework for processing **vast amounts of data in parallel** on large clusters of commodity hardware, **reliably and fault-tolerantly**. (Originally a Google idea from the early big-data days.)

You write two kinds of function:

```
   MAP      →  maps data to key-value pairs ("intermediate results")
               TRANSFORMS, reformats, extracts the data you need
                           │
                           ▼
   REDUCE   →  combines those intermediate results, applies algorithms
               AGGREGATES and distils down to the final answer
```

| Function | Job | Memory hook |
|---|---|---|
| **Mapper** | **Transform and prepare** data | *Prepare* |
| **Reducer** | **Aggregate** into a final answer | *Distil* |

> This is why MapReduce is relevant to **exploratory data analysis** — mappers transform/extract, which is exactly data prep.

> ⚠️ **But: Apache Spark has largely replaced MapReduce.** Thanks to YARN, Spark runs on your Hadoop cluster, using Hadoop's resource negotiator and file system — just **faster**.

---

# Part B — Apache Spark

## 3.2 What Spark is

> An **open-source distributed processing system** for big data workloads. Optionally installed on your EMR cluster. **The modern replacement for MapReduce.**

**Why it's fast:**
- **In-memory caching**
- **Optimised query execution**
- 🔑 **A Directed Acyclic Graph (DAG)** — its main trick. The DAG lets Spark understand **dependencies between steps** and **schedule them far more effectively** than MapReduce.

**APIs:** **Java, Scala, Python, R**

**Supports code reuse across:** batch processing, interactive queries, real-time analytics, machine learning, graph processing.

> ⚠️ **What Spark is NOT for: OLTP** (transactional databases) **or plain batch processing jobs.** It's for **transforming data as it comes in**. Expect this as a distractor.

## 3.3 How Spark works under the hood

```
   ┌──────────────────────────┐
   │   DRIVER PROGRAM         │   ← the code you write
   │   (SparkContext object)  │
   └────────────┬─────────────┘
                │ ① connects to
                ▼
   ┌──────────────────────────┐
   │   CLUSTER MANAGER        │   ← YARN, or Spark's own built-in one
   │   allocates resources    │
   └────────────┬─────────────┘
                │ ② acquires executors
                ▼
   ┌──────────────────────────┐
   │   EXECUTORS on nodes     │   ← run computations, store data
   │   ③ receive app code     │
   │   ④ receive tasks        │
   └──────────────────────────┘
```

1. The **driver program** (your code) coordinates everything via the **SparkContext**
2. SparkContext connects to a **cluster manager** — **YARN**, or **Spark's own built-in manager** if you're not on Hadoop
3. Spark **acquires executors** on cluster nodes — processes that **run computations and store data**
4. The **application code** is sent to the executors
5. SparkContext **sends tasks** to the executors to run

## 3.4 Spark components

```
┌──────────┬──────────────┬─────────┬──────────┐
│ Spark SQL│Spark Streaming│ MLlib  │ GraphX   │
├──────────┴──────────────┴─────────┴──────────┤
│              SPARK CORE                      │
└──────────────────────────────────────────────┘
```

### Spark Core — the foundation
Handles **memory management, fault recovery, scheduling, distributing and monitoring jobs, and interacting with storage systems.** APIs in Java, Scala, Python, R.

Its low-level data structure is the **RDD — Resilient Distributed Dataset**: a logical collection of data **partitioned across compute nodes**.

### Spark SQL — ⭐ the one to know
> A **distributed query engine** providing low-latency interactive queries **up to 100× faster than MapReduce**.

| Feature | Detail |
|---|---|
| **Optimiser** | **Cost-based optimiser** |
| **Storage** | **Columnar storage** + **code generation** for fast queries |
| **Data sources** | **JDBC, ODBC, JSON, HDFS, Hive, ORC, Parquet** |
| **Hive** | Can query Hive tables using **HiveQL** |

🔑 **The really important part:** Spark SQL exposes a **DataFrame** (Python) / **Dataset** (Scala), which has **largely replaced RDDs** in modern Spark.

> **Why that matters to you:** modern Spark code works much like a **pandas DataFrame** or a **relational database table**. You issue SQL commands, and Spark figures out how to turn that into a **distributed query across the whole cluster.**

### Spark Streaming
> Real-time analytics using Spark Core's fast scheduling.

**How it works:** data is ingested in **mini-batches**, and analytics run on them within the same application.

🔑 **The big advantage: code written for batch analytics can be applied to those mini-batches** — the *same code* works for both batch and real-time.

**Ingests from:** **Twitter, Kafka, Flume, HDFS, ZeroMQ**, and **AWS Kinesis**.

**Structured Streaming — the mental model:**

```
   An ordinary Spark Dataset = a database table
   A STREAMING Dataset       = a table that KEEPS GROWING
                               as new data arrives in real time

   → query it with WINDOWS OF TIME
     e.g. "the past hour of the stream", queried like a database
```

> **Structured Streaming models inbound streaming data as an *unbounded database table* you can query whenever you want.**

**Kinesis integration:** a Kinesis producer publishes to a **Kinesis Data Stream**, and the **KCL** (Kinesis Client Library) lets you build a **Spark Dataset on top of that stream** — then query it like any other Spark Dataset.

### GraphX
> A **distributed graph processing framework** on Spark.

⚠️ **Not charts and graphs** (that's QuickSight). This is **computer-science graphs** — a **data structure** of nodes and edges, e.g. **people in a social network**.

Provides **ETL, exploratory analysis, and iterative graph computation** to build and transform graph structures at scale.

---

## 3.5 ⭐ MLlib — the machine learning library

**The most exam-relevant part of Spark for us.**

> **What makes MLlib special: every algorithm is implemented in a distributed, scalable way.**

🔑 **The key insight:** many ML algorithms **don't naturally parallelise**. They have to be **reimagined** to spread the work across a cluster. MLlib has done that.

> **Compare:** run scikit-learn and your algorithm runs on **one machine**. Run MLlib and you can **train on massive datasets across an entire cluster.**

### What MLlib offers

| Category | Algorithms |
|---|---|
| **Classification** | **Logistic regression**, **Naïve Bayes** |
| **Regression** | Supported across a cluster |
| **Trees** | **Decision trees** |
| **Recommendation** | **Alternating Least Squares (ALS)** |
| **Clustering** | **K-Means** |
| **Topic modelling** | **LDA** — extract topics from documents, unsupervised |
| **Dimensionality / stats** | Distributed **SVD**, **PCA**, and statistics functions |
| **Workflow utilities** | **Pipelines**, **feature transformation**, **persistence** |

> 📌 **Spark can be used inside SageMaker** — covered later in the course.

---

## 3.6 Zeppelin — the notebook

> **A notebook for Spark** — run Spark code **interactively in a browser**.

| Capability | Detail |
|---|---|
| Run Spark code interactively | In a notebook environment |
| **Execute SQL queries** | Against your Spark data using **Spark SQL** |
| **Visualise results** | Charts and graphs with **matplotlib**, **seaborn** |

> **Why it matters:** it makes Spark feel like a **data science tool**, letting you pre-process data in a format data scientists already know.

*(Related: **EMR Notebooks** from Part 1 are the Jupyter-style equivalent with AWS integrations.)*

---
---

# 4. Feature Engineering & the Curse of Dimensionality

## 4.1 What is a "feature"?

A **feature** = one **column / attribute** of your training data. The model learns from these.

**Example — predicting how much money a person earns:**

| Feature | Likely useful? |
|---|---|
| Age | ✅ yes — earnings usually rise with experience |
| Years of education | ✅ yes |
| Job title | ✅ yes |
| Height | ❌ no — unrelated |
| Car they drive | 🤔 maybe — but it's probably a *result* of income, not a cause |
| Favourite colour | ❌ no — pure noise |

> The target (what you predict) is the **label**. Everything else you feed in is a **feature**.

## 4.2 What is feature engineering?

> **Feature engineering = using what you know about the data to decide which features to keep, how to transform them, and what new features to create.**

It's four jobs rolled into one:

```
   ┌──────────────────────────────────────────────────┐
   │  1. SELECT   → keep features that actually help  │
   │  2. TRANSFORM→ normalise / scale / encode        │
   │  3. REPAIR   → handle missing data               │
   │  4. CREATE   → derive new features (log, ratios, │
   │                combine two columns into one)     │
   └──────────────────────────────────────────────────┘
```

**Concrete examples of each:**

| Job | Example |
|---|---|
| **Select** | Drop `favourite_colour` — it has no relationship to salary |
| **Transform** | Salary ranges 0–500,000 but age ranges 0–100. Scale both to 0–1 so the model doesn't think salary is "more important" just because the numbers are bigger |
| **Transform (encode)** | `city = "Pune"` is text. A model needs numbers → one-hot encode it |
| **Repair** | 30% of rows have no `income` value. Drop them? Fill with the average? Predict it? **Your choice directly changes model quality.** |
| **Create (maths)** | Income is wildly skewed (most people earn ₹5L, a few earn ₹5Cr). Take the **log** → the trend becomes a neat straight line the model can learn |
| **Create (combine)** | You have `height` and `weight` → combine into **BMI**. Two features become one, and the new one is more meaningful |

### 🔑 The point the instructor really pushes

> **You cannot dump all your data into an algorithm and expect good results.**

Feature engineering is **the art** of ML — it comes from **domain knowledge and experience**, not from following steps mechanically. That is exactly **why the exam tests it so heavily**: AWS is using it to separate people with real-world experience from people who only read the theory.

## 4.3 ⭐ The Curse of Dimensionality

**This is the single most important idea in this lecture.**

> **The more features you have, the bigger the space the model must search — and the harder it becomes to find a good answer.**

### Build it up one dimension at a time

```
  1 feature (age)              →  a LINE
     0 ──────────────── 100       a person is one point on it

  2 features (age, height)     →  a SQUARE
     the person is a point somewhere in a flat area

  3 features (age, height, income) → a CUBE
     the person is a point floating inside a volume

  100 features                 →  a 100-dimensional space
     ...which is unimaginably huge, and your few thousand
     people are scattered like dust inside it
```

### Why that is bad — two reasons

**① Sparse data**

Imagine 1,000 people.

| Dimensions | What it feels like |
|---|---|
| 1 (age only) | 1,000 people packed along one short line → **lots of neighbours, clear patterns** |
| 3 | still reasonably crowded |
| 100 | each person is **alone in an enormous empty space** — no two people are "near" each other any more |

Patterns come from **similar examples sitting close together**. Spread them out over too many dimensions and that similarity disappears. The data becomes **sparse**, and the model can't find the signal.

**② Performance / training cost**

A neural network would need an input for **every single feature**, properly encoded. More features →

- **extremely wide** input layer
- probably **extremely deep** too, to capture all the relationships
- massively more compute, and much **harder to converge** on anything useful

> 💡 **Plain-English summary:** more features ≠ more accuracy. Beyond a point, more features make the model **worse**, not better.

## 4.4 How to actually reduce dimensions

### Method 1 — Experience and experimentation (the honest answer)

The real-world loop:

```
   add/remove a feature  →  retrain  →  did the metric improve?
          ↑                                      │
          └────────── no → drop it ──────────────┘
```

This relies on **domain knowledge and common sense**. It's not guessing randomly — it's informed trial and error.

### Method 2 — PCA (Principal Component Analysis) ⭐

> **Takes many features and squeezes them into fewer features, while preserving as much information as possible.**

**The catch worth remembering:**

> ⚠️ The features PCA produces are **artificial** — you **cannot label them**. They are mathematical combinations that capture the *essence* of the originals.

**Example:** feed PCA `height`, `weight`, `shoe_size`, `arm_length`. It might return **one** component that effectively means "overall body size" — but PCA won't tell you that. It just calls it `PC1`.

| Property | PCA |
|---|---|
| Type | 🔑 **Unsupervised** — no labels, no training needed |
| Does | Reduces many dimensions → few |
| Output | **Unlabellable, artificial** components |
| Cost | Needs **computational power** on large feature sets |
| Covered | In detail in the modelling section |

### Method 3 — K-Means clustering

Also a way to boil data down, and also **unsupervised**.

| | PCA | K-Means |
|---|---|---|
| Purpose | Compress many features into fewer | Group similar data points into **K clusters** |
| Supervised? | ❌ No | ❌ No |
| Output | Artificial components | A **cluster ID** per data point |

🔑 **Why "unsupervised" matters:** you don't need labelled data. Just throw your features in and it produces a smaller set of dimensions for you.

## 4.5 Where this fits in the exam

```
  Question says...                          →  Answer direction
  ───────────────────────────────────────────────────────────────
  "too many features / high dimensionality" →  PCA
  "reduce dimensions without labels"        →  PCA or K-Means (unsupervised)
  "model performs badly, data is sparse"    →  curse of dimensionality → reduce features
  "numeric ranges differ wildly"            →  normalise / scale
  "text or category column"                 →  encode (one-hot)
  "rows have missing values"                →  imputation strategy
  "skewed numeric distribution"             →  log transform
```

---
---

# 5. TF-IDF and N-grams

**Context:** this is the theory behind the lab — preparing text data at scale with **Apache Spark on EMR**, to build a tiny search engine over Wikipedia.

## 5.1 What problem is TF-IDF solving?

> **Given a search word, which document is the most relevant?**

**TF-IDF = Term Frequency × Inverse Document Frequency.** It scores **how special a word is to one particular document**.

## 5.2 The two halves

### TF — Term Frequency
> **How often a word appears *inside one document*.**

If a document says "machine learning" 40 times, that document is **probably about machine learning**. High TF = important to *this* document.

### DF — Document Frequency
> **How often that word appears *across the whole corpus*** (all of Wikipedia, every indexed web page, etc.).

High DF = a **boring, common word**. Words like **"the", "a", "and"** appear in *every* document, so they tell you nothing about any single one.

### Put them together

```
                      Term Frequency          (does this doc use the word a lot?)
   relevance  =  ──────────────────────
                   Document Frequency         (but is the word common everywhere?)
```

🔑 **Why it's called "inverse":** dividing by DF is mathematically the same as **multiplying by 1/DF** — the *inverse* of document frequency. Same maths, different name.

**Worked intuition:**

| Word in a doc about ML | TF | DF | TF-IDF | Verdict |
|---|---|---|---|---|
| "the" | very high | **very high** (every doc) | **low** | useless |
| "machine" | high | medium | **high** | ⭐ relevant |
| "learning" | high | medium | **high** | ⭐ relevant |
| "aardvark" | 1 | very low | low-ish | rare but not central |

## 5.3 ⚠️ The log detail

> In practice we use the **log of the inverse document frequency**, not the raw value.

**Why:** real word frequencies are distributed **exponentially** — a handful of words are wildly common and a long tail is rare. Taking the log **flattens that out**, giving a better weighting.

> 📌 Remember the pairing: **word frequencies are exponential → so take the log.** (Same reasoning as the log transform in Part 4.)

## 5.4 Limitations of TF-IDF

| Limitation | What it means |
|---|---|
| 🔑 **Bag of words** | A document is treated as just a **pile of words**. Word **order and relationships are ignored** — "dog bites man" and "man bites dog" look identical |
| **Synonyms** | "car" and "automobile" are counted as totally unrelated words |
| **Tenses** | "run", "ran", "running" → three different terms |
| **Abbreviations / misspellings** | "ML" vs "machine learning"; "recieve" vs "receive" |
| **Capitalisation** | Fixed easily — **lowercase everything** (what the lab does) |
| **Scale** | Mapping every term × every document into numbers is **genuinely hard** → 🔑 **this is why we use Spark** |

## 5.5 ⭐ N-grams — the fix for "bag of words"

Instead of only single words, also treat **groups of adjacent words** as terms.

**Sentence: `I love certification exams`**

| N-gram type | Terms produced |
|---|---|
| **Unigrams** (1 word) | `I` · `love` · `certification` · `exams` |
| **Bigrams** (2 words) | `I love` · `love certification` · `certification exams` |
| **Trigrams** (3 words) | `I love certification` · `love certification exams` |

> 🔑 An n-gram is every **sliding window** of N adjacent words. A sentence of *W* words gives **W − N + 1** n-grams.

**Why bother:** "machine learning" as a **bigram** means something completely different from "machine" and "learning" as two separate unigrams. N-grams claw back some of the word-order information that bag-of-words threw away.

## 5.6 ⭐ The TF-IDF matrix — AWS tests this exact example

The instructor flags this: **AWS's own sample questions dig into this matrix.** Know how to compute its shape.

**Corpus = 2 documents:**
- Doc 1: `I love certification exams`
- Doc 2: `I love puppies`

**Build the term list (unigrams + bigrams), de-duplicated:**

```
  UNIGRAMS (unique across BOTH docs)
    I · love · certification · exams · puppies          → 5
       ↑ "I" and "love" appear in both docs but are
         counted ONCE — terms are DEDUPLICATED

  BIGRAMS (unique across BOTH docs)
    "I love"  ← shared by both docs, still counted once
    "love certification"
    "certification exams"
    "love puppies"                                      → 4
                                               ─────────────
                                        TOTAL UNIQUE TERMS = 9
```

**The matrix:**

| | I | love | certification | exams | puppies | I love | love certification | certification exams | love puppies |
|---|---|---|---|---|---|---|---|---|---|
| **Doc 1** | … | … | … | … | 0 | … | … | … | 0 |
| **Doc 2** | … | … | 0 | 0 | … | … | 0 | 0 | … |

```
   ROWS    = documents   → 2
   COLUMNS = unique terms→ 9
   ───────────────────────────
   MATRIX DIMENSIONS = 2 × 9
```

> 🚨 **The trap:** people forget to **deduplicate** shared terms, or forget that **bigrams count as terms too**. Both mistakes give the wrong dimensions.

**The method to memorise:**

```
  1. List every unigram in the whole corpus → remove duplicates
  2. List every bigram  in the whole corpus → remove duplicates
  3. Columns = total unique terms
  4. Rows    = number of documents
```

TF-IDF's job is then to **fill in every cell** with a score for that term in that document.

## 5.7 Building a search engine with it

The simplest possible search algorithm:

```
   OFFLINE (the expensive part)
   ① Compute TF-IDF for every term in every document, ahead of time
      └─ this is the PREPROCESSING, and it's why we need Spark on EMR

   AT SEARCH TIME (cheap)
   ② User types a search term
   ③ Sort documents by their TF-IDF score for that term
   ④ Show the top results
```

> 🔑 **The point of the lab:** the heavy work is **preprocessing at scale**, which is exactly what this section of the course is about. Spark/MLlib on EMR distributes that work across a cluster — a single machine can't tokenise and score all of Wikipedia.

---
---

# 6. Lab — TF-IDF on EMR Studio with PySpark

**Goal:** build a tiny Wikipedia search engine using TF-IDF, running on Spark via EMR Studio.

> 📌 **The instructor says it directly: the exam does not ask you to write code.** So the notes below focus on the **architecture, the workflow, and the cleanup** — not the PySpark syntax.

## 6.1 ⭐ The EMR Studio hierarchy

This is the part worth memorising. Four layers, nested:

```
   ┌─────────────────────────────────────────────────┐
   │  EMR STUDIO                                     │  ← the shared IDE for your team
   │   (collaboration, multiple people)              │     has COLLABORATION features
   │                                                 │
   │   ┌─────────────────────────────────────────┐   │
   │   │  WORKSPACE                              │   │  ← the new name for "the notebook"
   │   │   (the Jupyter environment)             │   │     the env your notebook runs in
   │   │                                         │   │
   │   │   ┌─────────────────────────────────┐   │   │
   │   │   │  EMR SERVERLESS APPLICATION     │   │   │  ← actually RUNS the Spark code
   │   │   │   (or your own EC2 cluster)     │   │   │
   │   │   └─────────────────────────────────┘   │   │
   │   └─────────────────────────────────────────┘   │
   └─────────────────────────────────────────────────┘
```

| Layer | What it is |
|---|---|
| **EMR Studio** | The top-level **shared IDE**. Designed for **teams** — so in the real world you name it after the work group, not the task |
| **Workspace** | 🔑 **The modern name for the EMR Notebook.** The environment the Jupyter notebook lives in |
| **EMR Serverless application** | The **compute** that actually executes the Spark job (from Part 2) |

> 💡 **Why this is a big deal:** it *used to* require opening an **SSH tunnel** to reach a notebook running on an EMR cluster node. Now Studio handles it, and the compute can be **serverless** — no cluster to provision at all.

## 6.2 🚨 Do not run this as the root account

> **Use an IAM user, not the root user.**

**Why:** EMR Studio must **automatically attach IAM permissions** to your user so the serverless application can run. **It cannot do that for the root user.**

**Symptom if you ignore it:** permission errors, or the notebook "runs" and silently does nothing.

> 📌 This is also just general AWS best practice — and it matches your own account rules: never do hands-on work as root.

## 6.3 Setup choices in the lab

| Setting | Choice | Why |
|---|---|---|
| Studio type | **Interactive workload** (the quickstart default) | We want an interactive PySpark notebook |
| Compute | **EMR Serverless application** | No cluster to set up ourselves |
| S3 bucket | **Let it create one** | Saves IAM work |
| Service role | **Let it create one** | Same |
| Kernel | **PySpark** | Needed for Spark — plain Python won't do |

**The "Custom" option exists** if you need finer control: specific IAM permissions, specific S3 buckets, or **your own EC2-based EMR cluster** instead of serverless. **Not needed for the exam.**

### The S3 access shortcut used in the lab
Because no custom config was made, the notebook only has permission for the **bucket Studio auto-created** (found under **Workspace Storage**). So the data file is uploaded *there*.

> **To use a different bucket you'd need:** VPC network access to reach S3, **plus** IAM permissions on that bucket. 🔑 That pairing — **network path + IAM permission** — is a recurring exam theme.

## 6.4 ⭐ The actual data-preparation workflow

This is the real content of the lecture — the preprocessing steps.

```
   ① LOAD        raw TSV from S3 → Spark DataFrame
                 problem: no column names
                        │
   ② NAME        reload with schema: id, title, time, document
      COLUMNS            │
   ③ EXPLORE     count null documents  →  found 1  (a corrupt record)
      (EDA)              │
   ④ CLEAN       filter isNotNull  →  re-count  →  0 ✅
                        │
   ⑤ TOKENIZE    split each article into individual words
                        │
   ⑥ HASHING TF  map each unique word → a unique NUMBER
                 and count occurrences  =  TERM FREQUENCY
                        │
   ⑦ IDF         apply inverse document frequency
                 → final "features" column = TF-IDF scores
                        │
   ⑧ SEARCH      hash the query word → pull its score per doc → sort
```

### Why tokenizing and hashing are needed at all

> 🔑 **The TF-IDF model requires numbers, not words.**

So every unique word must be **mapped to a unique number**. That's the job of:

| Spark MLlib tool | What it does |
|---|---|
| **Tokenizer** | Splits the article text into a **list of individual words** |
| **HashingTF** | Maps each unique word to a **numeric hash**, and counts occurrences → gives you **TF** |
| **IDF** | Takes those raw TF features and produces the final **TF-IDF scores** |

> 📌 **HashingTF gets you only halfway** — it produces **term frequency** alone. You still need the **IDF** step to finish the job.

The result is stored as a **sparse vector** — most documents contain only a tiny fraction of all the words in the corpus, so nearly every value is zero. Storing only the non-zeros is what makes this feasible.

### Handling the one null document
There was **1 null document**, and it was a **corrupt record**. The decision: **drop it**.

> 💡 **The reasoning matters more than the action.** Missing data is a real feature-engineering decision (Part 4). Here, **one bad row out of many** → dropping it is clearly safe. If it had been 30% of the data, dropping would have been the wrong answer.

## 6.5 Searching — why it needs an extra step

You cannot just search for the word `"Gettysburg"`, because the model works in numbers.

```
   "Gettysburg"
        │  run it through the SAME HashingTF model
        ▼
     116,775        ← the hash value representing that term
        │
        ▼
   extract the TF-IDF score at that hash for every document
        │
        ▼
   ORDER BY score DESC
```

> 🔑 **The key idea: you must transform the query with the *same* model used on the training data.** Use a different hashing model and the numbers mean nothing.

**Results for "Gettysburg":**

| Rank | Article | Sensible? |
|---|---|---|
| 1 | Abraham Lincoln | ✅ (Gettysburg Address) |
| 2 | Abner Doubleday | ✅ (Civil War figure) |
| 3 | American Civil War | ✅ |
| 4 | Austin, Texas | 🤔 borderline |
| 5 | Assyria | ❌ noise |

> **Honest takeaway:** the top results are genuinely good, and quality degrades down the list. That's normal for a bag-of-words method with no synonym/context handling (Part 5's limitations, showing up in practice).

## 6.6 🚨 Cleanup — delete in this order

**Nested resources must be deleted innermost-first.** You cannot delete a parent while its child is still alive, and you cannot delete an application until it's **stopped**.

```
   ① EMR Serverless application  →  STOP it, wait, then DELETE
   ② Workspace                   →  delete
   ③ EMR Studio                  →  delete
   ④ (optional) leftover S3 objects + the IAM role — negligible cost
```

| Step | Where to find it |
|---|---|
| Serverless app | EMR → **Manage Applications** |
| Workspace | EMR Studio → **Workspaces** |
| Studio | EMR → **Studios** |

> ⚠️ **Why this matters for you personally:** idle EMR Serverless applications and Studio resources **keep billing**. This is the same trap as Part 2 — *stopping is not deleting*. The instructor warns that SageMaker Studio can run up a **$1,000 monthly bill** if forgotten.

## 6.7 Honest notes from the lab

- Spinning up the serverless application is **flaky** — sometimes it reports "running" but produces no output. **Retry** until you get a working instance.
- A **single xlarge instance is borderline** for this workload, so jobs occasionally fail. Retry.
- **Restarting the kernel** has the useful side effect of forcing the serverless application to finish spinning up.

---
---

# 7. Imputing Missing Data

> **Imputation = filling in missing values.**

In the real world **almost every dataset has gaps**. How you fill them directly changes model quality — this is a core feature-engineering decision (Part 4).

## 7.1 ⭐ The ranking — read this first

This lecture is really **one ranked list**. If you remember nothing else, remember the order:

```
   WORST  ┌────────────────────────────────────────────┐
          │  Drop the rows                             │  quick & dirty
          │  Mean / median replacement                 │  fast, naive
          │  Copy a similar field                      │  simple, sometimes sensible
          │  KNN           (numerical data)            │  uses relationships ✅
          │  Regression                                │  uses relationships ✅
          │  Deep learning (categorical data)          │  best results, most effort
          │  MICE                                      │  ⭐ state of the art
          │  GET MORE REAL DATA                        │  🏆 genuinely the best
   BEST   └────────────────────────────────────────────┘
```

> 🚨 **The exam heuristic the instructor spells out:** if a question asks for the **best** way to impute missing data, the answer is **almost never "mean replacement"** and **almost never "drop the rows"**. Those two are the tempting-but-wrong options.

---

## 7.2 Mean replacement

> **Replace each missing value with the mean of that *column*.**

```
   age column:  25, 32, ??, 41, 28        mean of the others = 31.5
                        ↓
                25, 32, 31.5, 41, 28
```

### 🔑 Column, not row
Take the mean of **all other observations of that same feature**. Averaging the *other features in that row* would be meaningless — you can't average someone's age with their income.

### ✅ Advantages
| Advantage | Why |
|---|---|
| **Fast and easy** | Essentially one line of code |
| **Doesn't change the overall mean** | You're inserting the mean, so the column mean stays the same |
| **Doesn't change the sample size** | No rows are lost |

### ⚠️ Use **median** when there are outliers

> **Outliers skew the mean. The median is far less sensitive to them.**

**Example:** a dataset of people with an `income` column. Some people don't report income because they consider it sensitive. If a few **billionaires** are in the data, the **mean income is dragged wildly high** — so every missing value gets filled with an absurd number.

| | Sensitive to outliers? | Use when |
|---|---|---|
| **Mean** | ✅ Yes, very | Data is roughly symmetric |
| **Median** | ❌ Much less | 🔑 **Data has outliers / is skewed** |

### ❌ Why it's still a weak method

**Problem 1 — it ignores correlations between features.**

> It works **only at the column level**, so any relationship between features is completely missed.

**The example to remember:** there is obviously a relationship between **age** and **income**. Mean replacement doesn't know that. So it will happily tell you that a **10-year-old earns $50,000 a year**, because that's the column average.

**Problem 2 — it doesn't work on categorical features.**

You can't take the mean of `city` or `job_title`.

> 📌 **The closest equivalent for categories: use the most frequent value (the mode).** Same spirit as mean replacement, but not the same thing — and just as naive.

---

## 7.3 Dropping the rows

> **The quickest and easiest option — and almost never the best one.**

### When it's acceptable
- You have **plenty of data**
- **Few rows** are affected (the single corrupt record in the Part 6 lab is a perfect example)
- You're **experimenting quickly**, not building production

### 🚨 The real danger — bias

> **Does the missingness itself correlate with something?**

**The example to remember:** people with **very high or very low incomes** are **more likely to refuse to report it**. So dropping all rows with missing income **systematically removes the rich and the poor** from your dataset. The model is then trained only on middle incomes — and will be badly wrong at the extremes.

```
   Original data:   poor ░░░  middle ████████  rich ░░░
   After dropping:         middle ████████
                    ↑ entire groups silently deleted ↑
```

> 🔑 **The test to apply: is the missing data random, or is there a pattern to who is missing?** If there's a pattern, dropping **biases your dataset**.

> 💡 **Practical verdict:** fine for quick experimentation, **don't leave it in production**.

---

## 7.4 Substitute a similar field

A simple middle-ground option.

**Example:** a dataset of **movie reviews** with two columns — a **short review summary** and a **full text review**. If the full text is blank, **copy the summary into it**.

> **Almost anything is better than dropping data**, and this costs nearly nothing.

---

## 7.5 ⭐ Use machine learning to impute (the production answer)

> **A slightly meta idea: build a model whose job is to predict the missing values for your other model.**

### KNN — K Nearest Neighbours

> **Find the K most *similar* rows, and average their value for the missing feature.**

```
   Row with missing income
            │
            │ measure distance to every other row
            │ (e.g. Euclidean distance on normalised features)
            ▼
   Pick the K=10 most similar rows
            ▼
   Average THEIR income  →  use that as the imputed value
```

| | |
|---|---|
| ✅ **Big advantage** | 🔑 It **uses relationships between the other features** — exactly what mean replacement cannot do. A 10-year-old's nearest neighbours are other children, so you won't get the $50,000 nonsense |
| ⚠️ **Limitation** | Assumes **numerical** data — averaging a category doesn't work |
| 📌 **Nuance** | Categorical KNN *is* possible using **Hamming distance**, but KNN is **generally a better fit for numerical data** |

### Deep learning — for categorical data

> 🔑 **Neural networks are excellent at categorisation**, so a deep learning model is the strong choice for imputing **categorical** features.

| | |
|---|---|
| ✅ | **Hard to beat the results** |
| ❌ | **Complicated** — lots of code, lots of tuning, heavy computation |

### Regression

Run a **multiple regression** on the other features to predict the missing one. Can capture **linear or non-linear** relationships. Perfectly reasonable.

### MICE — ⭐ remember this acronym

> **MICE = Multiple Imputation by Chained Equations.**

> **The state of the art for imputing missing data**, and an advanced form of the regression idea.

> 📌 **The instructor's tip, in his words:** he didn't personally see it on the exam, but *"if I were writing the exam, I might put that on there."* **If "MICE" appears as an option for "what's a good way to impute missing data", it's very likely the correct answer.**

---

## 7.6 🏆 The actual best answer: get more data

> **It's hard to beat just collecting more, better-quality real data.**

Imputation is fundamentally **covering up a gap**. If you can go back to the source and collect complete data, do that instead.

> **Better quality data in → better results out.** Imputation is what you do when you genuinely *can't* get more.

## 7.7 Quick decision guide

```
  Situation                                   →  Approach
  ───────────────────────────────────────────────────────────────────
  Can you collect more real data?             →  🏆 do that
  Question asks for the BEST imputation       →  ⭐ MICE
  Missing NUMERICAL feature                   →  KNN or regression
  Missing CATEGORICAL feature                 →  deep learning
  Column has heavy OUTLIERS                   →  median, not mean
  Categorical + need something quick          →  most frequent value (mode)
  Another column holds similar info           →  copy that field across
  One corrupt row, plenty of data             →  dropping is fine
  Missingness correlates with something       →  🚨 do NOT drop — you'll bias the data
```

---
---

# 8. Handling Unbalanced Data

> **Unbalanced data = a big gap between the number of positive and negative cases in your training data.**

## 8.1 🚨 First — fix the terminology

This trips people up, and the instructor says it caught him too:

> **"Positive" does NOT mean good. "Negative" does NOT mean bad.**

> 🔑 **Positive simply means: *the thing you are testing for*.**

| Model's job | Positive case | Negative case |
|---|---|---|
| Detect **fraud** | **Fraud** ✅ positive — even though fraud is terrible | Legitimate transaction |
| Detect **disease** | **Having the disease** | Being healthy |
| Detect **pod crash** | **The crash** | Normal running |

> 💡 Think of it like a test result: a "positive COVID test" isn't good news. It just means *the thing was detected*.

## 8.2 The problem, with the classic example

**Fraud detection.** Real fraud is rare — say **0.01%** of transactions.

```
   Training data:
   ████████████████████████████████████████████  99.99%  NOT fraud
   ▏                                              0.01%  fraud
```

**What the model learns:**

> *"If I just predict NOT FRAUD every single time, I'm right 99.99% of the time. Great accuracy!"*

```
   Model accuracy:  99.99%   ← looks fantastic
   Fraud detected:  0        ← completely useless
```

> 🚨 **This is the whole point: high accuracy can hide a model that has learned nothing.** It isn't predicting — it's guessing "no" every time.

> 📌 **The instructor notes this is mainly a problem with neural networks.**

---

## 8.3 Oversampling — clone the minority

> **Take samples from the minority class and duplicate them, at random.**

```
   Before:  fraud ▏            not-fraud ████████████████
   After:   fraud ████████     not-fraud ████████████████
            ↑ same few rows, copied over and over
```

> 💡 **The surprising part:** you'd think making identical copies couldn't possibly help — but **with neural networks it does.**

**Verdict:** simple, cheap, no information lost. Just blunt.

---

## 8.4 Undersampling — delete the majority

> **Instead of adding minority samples, remove some majority ones.**

```
   Before:  fraud ▏   not-fraud ████████████████
   After:   fraud ▏   not-fraud ████
                      ↑ real data thrown away
```

> 🚨 **Throwing data away is usually the wrong answer — you are discarding information.**

### The one case where it's defensible

> **A scaling problem** — you simply have more data than your hardware can process.

But even then:

> 🔑 **The better fix is to get more compute and scale out on a cluster** — not to delete data. *(Which is exactly what EMR/Spark from Parts 1–3 are for.)*

> 📌 **Exam read: if "undersampling" is an option, it's usually the weak answer.**

---

## 8.5 ⭐ SMOTE — the good answer

> **SMOTE = Synthetic Minority Over-sampling TEchnique.**

> **It artificially *generates new* minority samples using K-Nearest Neighbours — rather than just copying existing ones.**

### How it works

```
   For each sample in the MINORITY class:
        │
        ① run KNN → find its nearest neighbours
        │
        ② take the MEAN of those neighbours
        │
        ▼
   ③ create a NEW synthetic sample from that average
```

> 🔑 **Why it beats plain oversampling:** the new rows are **fabricated but grounded in real data**. Oversampling gives you the same row 50 times; SMOTE gives you 50 *plausible new* rows.

> 📌 **It does both:** generates new minority samples **and** undersamples the majority class.

| Method | What it does | Quality |
|---|---|---|
| Oversampling | **Copies** existing minority rows | Basic |
| Undersampling | **Deletes** majority rows | ⚠️ Usually bad |
| **SMOTE** | **Creates new** minority rows via KNN averages | ⭐ **Best of the three** |

> 🧠 **Note the repeat:** KNN appeared in Part 7 for imputation, and appears again here for SMOTE. Same tool, two different jobs — "find similar rows and average them."

---

## 8.6 Adjusting the threshold

A completely different angle — **don't change the data, change the decision point.**

> **Classification models don't output "fraud / not fraud". They output a *probability*.** *You* choose the cut-off.

```
   model says: "87% chance this is fraud"

   threshold = 0.90  →  not flagged
   threshold = 0.50  →  FLAGGED
```

### Which way to move it

```
   RAISE the threshold  ↑        LOWER the threshold  ↓
   ────────────────────────      ────────────────────────
   fewer things flagged          more things flagged
   ✅ fewer FALSE POSITIVES      ✅ fewer FALSE NEGATIVES
   ❌ more FALSE NEGATIVES       ❌ more FALSE POSITIVES
   (you miss real fraud)         (you annoy real customers)
```

> 🔑 **It is always a trade-off. You cannot reduce both at once by moving a threshold.**

### ⭐ The real question: which error costs more?

**Fraud example, both directions:**

| Choice | Consequence |
|---|---|
| **Raise** the threshold | Fewer customers get their card wrongly blocked — but **real fraud slips through** |
| **Lower** the threshold | Catch more fraud — but **more customers are wrongly interrupted** |

> **For fraud, you're often better off being wrong in the "flag it anyway" direction** — missing real fraud usually costs more than a false alarm.

> 🚨 **The exam framing: weigh the cost of a false positive against the cost of a false negative, and set the threshold accordingly.** This is a judgement about the business, not about the model.

---

## 8.7 ⚠️ Where the lecture oversimplifies

Two clarifications. **Answer the exam the way the course teaches it** — these are for your real understanding.

**1. SMOTE does not undersample the majority class.**

The lecture says SMOTE *"both generates new samples and under-samples the majority class."* Plain **SMOTE only oversamples the minority class**. Combining the two is a *separate* technique:

| Method | What it does |
|---|---|
| `SMOTE` | Oversamples the minority only |
| `SMOTEENN` | SMOTE **+** Edited Nearest Neighbours cleanup |
| `SMOTETomek` | SMOTE **+** Tomek-links cleanup |

**2. SMOTE interpolates — it doesn't take the plain mean of the neighbours.**

The lecture describes "taking the mean of those neighbours". The actual algorithm:

```
  ① pick a minority sample  A
  ② find its K nearest minority neighbours
  ③ pick ONE of them at random          → B
  ④ pick a random point ON THE LINE between A and B

        A ●────────✦────────● B
                   ↑
            the new synthetic sample
```

> **Why the distinction matters:** averaging all K neighbours would pull every synthetic point toward the centre of the cluster. Random interpolation spreads new points **across the minority region**, which is what actually gives SMOTE its variety.

> 📌 Both of these are close enough that the lecture's version still answers exam questions correctly. Just don't carry the wrong mental model into real work.

---

## 8.8 Quick decision guide

```
  Situation                                      →  Answer
  ─────────────────────────────────────────────────────────────────
  "Best way to handle unbalanced data"           →  ⭐ SMOTE
  Rare positive class, high accuracy but useless →  unbalanced data problem
  Need more minority samples, cheaply            →  oversampling (copies)
  Too much data for the hardware                 →  undersampling… but better: more compute
  Too many false positives                       →  RAISE the threshold
  Missing too many real cases                    →  LOWER the threshold
```

---

## 8.9 Relevance for an AI-oriented DevOps engineer

| | |
|---|---|
| 🛠️ **Job** | **Threshold tuning** is the one piece you'll genuinely touch. It's the same skill as tuning an alerting rule: too sensitive and you drown the team in noise, too strict and you miss the real incident. Same trade-off, different domain |
| 🛠️ **Job** | **The threshold belongs in config, not in the model.** It's a servable parameter you can change without retraining — so it should be deployable on its own, and versioned alongside the model |
| 🛠️ **Job** | 🚨 **Resampling-before-splitting is a pipeline bug you can catch in review.** If SMOTE runs before `train_test_split`, the evaluation numbers are fiction |
| 🧠 **Context** | Knowing *why* a model with 99.99% accuracy can be worthless — so you don't accept "accuracy" as a deployment gate, and so you understand what a data scientist means by "the classes are imbalanced" |
| 📝 **Exam** | **SMOTE's full name and mechanism**, and the oversampling/undersampling ranking. Memorise the cue, don't go deeper |

---
---

# 9. Handling Outliers

Three questions this lecture answers: **how do you identify outliers, should you remove them, and what does AWS use?**

First we need two pieces of maths — and they're genuinely easy.

## 9.1 Variance (σ²)

> **Variance = the average of the squared differences from the mean.**

### Worked example — people standing in a queue each hour

**Data: `1, 4, 5, 4, 8`**

**Step 1 — find the mean**
```
   (1 + 4 + 5 + 4 + 8) ÷ 5  =  22 ÷ 5  =  4.4
```

**Step 2 — find each difference from the mean**

| Value | minus mean | Difference |
|---|---|---|
| 1 | 1 − 4.4 | **−3.4** |
| 4 | 4 − 4.4 | −0.4 |
| 5 | 5 − 4.4 | 0.6 |
| 4 | 4 − 4.4 | −0.4 |
| 8 | 8 − 4.4 | **3.6** |

**Step 3 — square each difference**

| Difference | Squared |
|---|---|
| −3.4 | **11.56** ← far from mean, big number |
| −0.4 | 0.16 |
| 0.6 | 0.36 |
| −0.4 | 0.16 |
| 3.6 | **12.96** ← far from mean, big number |

### 🔑 Why square them? Two reasons
1. **Negatives would cancel out positives** and the total would collapse to zero. Squaring makes every difference positive.
2. **It amplifies outliers.** Being far from the mean gets punished much harder than being close — look at `11.56` vs `0.16` above.

**Step 4 — average the squared differences**
```
   (11.56 + 0.16 + 0.36 + 0.16 + 12.96) ÷ 5  =  25.2 ÷ 5  =  5.04

   VARIANCE = 5.04
```

## 9.2 Standard deviation (σ)

> **Standard deviation = the square root of the variance.**

```
   σ  =  √5.04  =  2.24
```

> 🔑 **This is why variance is written σ² — sigma *squared*.** Sigma (σ) is the standard deviation, so squaring it gives the variance. The notation is telling you the relationship.

**In practice we talk about standard deviation far more than variance**, because it's back in the original units (people, dollars) instead of squared units.

## 9.3 ⭐ Using σ to identify outliers

> **A value within **one standard deviation** of the mean is a "typical" value. Values beyond that are candidates for being outliers.**

**Our data again — mean 4.4, σ 2.24:**

```
         mean − σ              mean              mean + σ
            2.16               4.4                 6.64
   ──────────┼──────────────────┼──────────────────┼──────────
    1                4    4           5                     8
    ↑                └── inside the range ──┘               ↑
  OUTLIER                                               OUTLIER
```

- `1` is below 2.16 → **outlier**
- `8` is above 6.64 → **outlier**

> 💡 **The real value here: you no longer have to eyeball it.** "That number looks weird" becomes "that number is 2.1 standard deviations from the mean." It's a **mathematical basis**, not a guess.

### ⚠️ But the cut-off is still a judgement call

> **How many standard deviations counts as an outlier — 1? 2? 3? — is your decision.**

There is **no hard-and-fast rule**. You look at the data, the histogram, the distribution, and decide. Describing a point as *"three standard deviations from the mean"* is the standard way to say **how much** of an outlier it is.

## 9.4 Box-and-whisker plots — the other method

> Box plots have outlier detection **built in**, and they define an outlier as lying beyond **1.5 × the interquartile range (IQR)**.

```
         ┌───┬────────┐
    ○    │   │        │        ○  ○
         └───┴────────┘
    ↑      the box = middle 50%        ↑
  outlier   (the interquartile range)  outliers

   whiskers extend to 1.5 × IQR; anything past them is an outlier
```

> 📌 **Two numbers to keep straight: standard deviation uses *your chosen* multiple of σ; box plots use the fixed convention of *1.5 × IQR*.**

## 9.5 ⭐⭐ AWS Random Cut Forest

> **Random Cut Forest (RCF) = AWS's own anomaly/outlier detection algorithm.**

**Where it appears:**

| Service | Use |
|---|---|
| **Amazon QuickSight** | Anomaly detection in dashboards |
| **Kinesis Data Analytics** | 🔑 Anomaly detection on **streaming** data |
| **Amazon SageMaker** | Built-in algorithm |
| …and more | It keeps spreading across AWS |

> 🚨 **The instructor's direct tip: "Amazon seems really, really proud of their Random Cut Forest algorithm."** If a question mentions **outlier or anomaly detection** and **Random Cut Forest** is an option, **there's a very good chance it's the answer.**

---

## 9.6 ⭐ Should you actually remove outliers?

**This is the part that requires thought, not maths.**

> **Remove outliers when they are not consistent with what you're trying to model. Do NOT remove them just because they're inconvenient.**

### ✅ Cases where removing is legitimate

| Example | Why |
|---|---|
| **Collaborative filtering / movie recommendations** | A handful of **power users** who rated *every* movie ever made would have **inordinate influence** over everyone else's recommendations. You don't want a few people steering the whole model |
| **Users with too few ratings** | The opposite end — too little signal to be useful |
| **Web log data** | 🔑 An outlier may mean **something is wrong with your data**: **bots, malicious traffic, automated agents**. These aren't humans, and you're trying to model humans |

### ❌ The case where removing is *wrong*

> **If someone asks for the mean income in the United States, you cannot throw out the billionaires because you dislike them.**

Those billions genuinely **do** push the mean up. That's a real fact about the data.

```
   Removing them = fudging your numbers.
   If they wanted a figure unaffected by billionaires,
   they would have asked for the MEDIAN.
```

> 🔑 **The principle: "don't fudge your numbers by throwing out outliers — but do throw out outliers that aren't consistent with what you're modelling."**

## 9.7 The income-inequality demo

Set-up: a **normal distribution of incomes centred on $27,000**, plus **one billionaire** appended.

```
   BEFORE removing the outlier
   │█
   │█                                              ·  ← the billionaire
   └───────────────────────────────────────────────────
     ↑ every normal person squashed into one thin bar

   AFTER rejecting outliers beyond 2σ
   │      ▁▃▅█████▅▃▁
   └───────────────────────────────────────────────────
          ↑ a readable distribution, mean back near $27,000
```

**The reject-outliers function used:** compute the **median**, compute the **standard deviation**, and discard anything beyond **two standard deviations**.

> 📌 **Note it used the median, not the mean, as the centre point** — deliberately, because (as in Part 7) **the median is far less affected by the very outliers you're trying to find**. Using the mean would let the billionaire distort the very thing meant to detect the billionaire.

> **The closing question he leaves you with:** *is it actually appropriate to throw away that billionaire?* It depends entirely on the **business outcome you're trying to achieve**.

## 9.8 In Python

**The maths from 9.1–9.2, verified:**

```python
import numpy as np

data = np.array([1, 4, 5, 4, 8])

print(data.mean())    # 4.4
print(data.var())     # 5.04   ← variance (σ²)
print(data.std())     # 2.2449 ← standard deviation (σ)

# the outlier test from 9.3
mean, sd = data.mean(), data.std()
print([x for x in data if abs(x - mean) > sd])   # [1, 8]  ✅
```

> 📌 **One gotcha:** `np.var()` divides by **n** (population variance — what the lecture computes), while `pandas.Series.var()` divides by **n−1** (sample variance) by default. Same data, slightly different numbers. Use `ddof=0` in pandas to match NumPy.

**The reject-outliers function he demos:**

```python
def reject_outliers(data, m=2):
    centre = np.median(data)        # median, not mean — deliberate
    sd     = np.std(data)
    return data[abs(data - centre) < m * sd]

incomes = np.random.normal(27000, 15000, 10000)
incomes = np.append(incomes, [1_000_000_000])    # one billionaire

print(incomes.mean())                      # ~127,000  ← wrecked
print(reject_outliers(incomes).mean())     # ~27,000   ← sane again
```

**The box-plot / IQR method from 9.4:**

```python
q1, q3 = np.percentile(data, [25, 75])
iqr = q3 - q1
lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr    # the 1.5 × IQR rule
outliers = data[(data < lower) | (data > upper)]
```

---

## 9.9 ⚠️ Where the lecture oversimplifies

Three clarifications. **Answer the exam as taught** — these are for real-world use.

**1. "Within one standard deviation is typical" is a weak outlier rule.**

In a normal distribution:

| Range | Data inside | Data *outside* |
|---|---|---|
| **1σ** | ~68% | **~32%** |
| **2σ** | ~95% | ~5% |
| **3σ** | ~99.7% | ~0.3% |

> 🚨 **Flagging everything beyond 1σ would mark roughly a third of perfectly normal data as outliers.** In practice people use **2σ or 3σ**. The lecture does say the multiple is a judgement call — just don't take 1σ as a sensible default. (His own demo code uses `m=2`.)

**2. Using standard deviation to find outliers is partly self-defeating.**

Look at the demo again: it centres on the **median** (robust) but measures spread with the **standard deviation** — and σ is itself massively inflated by the billionaire you're trying to detect. The outlier widens the net that's meant to catch it.

> **The properly robust version** uses **MAD (Median Absolute Deviation)**, where both the centre *and* the spread resist outliers:

```python
from scipy.stats import median_abs_deviation

def reject_outliers_mad(data, m=3):
    centre = np.median(data)
    mad = median_abs_deviation(data, scale="normal")   # robust spread
    return data[abs(data - centre) < m * mad]
```

> 📌 Not exam material. But if you ever build outlier filtering for real, **MAD over σ**.

**3. "Kinesis Analytics" has been renamed.**

The service the lecture calls **Kinesis Data Analytics** is now **Amazon Managed Service for Apache Flink**. AWS has also been winding down the older SQL-based variant, which is where the `RANDOM_CUT_FOREST` SQL function lived.

> **For the exam:** the association **Random Cut Forest ↔ streaming anomaly detection ↔ Kinesis** is still what's being tested, and exam questions lag behind renames. Know both names.

---

## 9.10 Quick decision guide

```
  Situation                                        →  Answer
  ──────────────────────────────────────────────────────────────────
  AWS service for anomaly/outlier detection        →  ⭐⭐ Random Cut Forest
  Anomaly detection on a STREAM                    →  Kinesis Analytics + RCF
  Identify outliers mathematically                 →  standard deviations from the mean
  Box plot definition of an outlier                →  beyond 1.5 × IQR
  Bots / malicious traffic in web logs             →  remove — not what you're modelling
  Power users dominating recommendations           →  remove — undue influence
  Billionaires skewing a requested MEAN            →  🚨 keep them — that's real data
  Want a figure outliers can't skew                →  use the MEDIAN instead
```

## 9.11 Relevance for an AI-oriented DevOps engineer

| | |
|---|---|
| 🛠️ **Job** | **This is the most directly useful part of Section 3 for you.** Outlier/anomaly detection *is* observability. Standard-deviation-based thresholds are how dynamic alerting works, and **Kinesis Analytics + Random Cut Forest** is a real pattern for anomaly detection on streaming telemetry. You may well build this, not just study it |
| 🛠️ **Job** | **Mean vs median** matters in your own dashboards — one slow request can wreck a mean latency figure, which is exactly why **p50/p95/p99 percentiles** exist rather than averages |
| 🧠 **Context** | The judgement question — *is this outlier bad data or real data?* A traffic spike could be a bot (discard) or a genuine launch (keep). Same decision you make reading a metrics graph |
| 📝 **Exam** | **Random Cut Forest + which services host it**, and **1.5 × IQR** for box plots. The variance/σ arithmetic is unlikely to be computed by hand, but know **σ² = variance, σ = standard deviation** |

---
---

# 10. Binning, Transforming, Encoding, Scaling, Shuffling

The remaining five feature-engineering techniques. **One-hot encoding and scaling are the two most exam-likely.**

---

## 10.1 Binning

> **Binning = turning numerical data into categorical data by grouping values into ranges.**

```
   age 22.37  ─┐
   age 25     ─┼──→  bin: "20s"
   age 29     ─┘

   age 31     ─┐
   age 38     ─┴──→  bin: "30s"
```

Instead of training on "this person is 22 years and 3 months old", you train on "this person is **a 20-something**."

### Why do it?

**Reason 1 — ⭐ uncertainty in your measurements (the legitimate one)**

> If your measurement isn't precise, there's **no real information** in `22.37` vs `22.38`.

People misremember their birthday, or give different answers on different days. **Binning covers up imprecision in the measurement.**

**Reason 2 — you want to use a model that works on categorical data**

> ⚠️ **The instructor calls this questionable.** Binning **throws information away**. If this is your reason, think hard about why.

> 🔑 **The rule: the only genuinely legitimate reason to bin is to remove uncertainty or error in the underlying measurements.**

### ⭐ Quantile binning

> **Quantile binning categorises data by its place in the *distribution*, so that every bin ends up with an equal number of samples.**

```
   ORDINARY binning (by range)        QUANTILE binning (by count)
   20s:  ████████████                 bin 1:  ████
   30s:  ████                         bin 2:  ████
   40s:  █                            bin 3:  ████
   ↑ wildly uneven bin sizes          ↑ EQUAL number of samples in each
```

> 📌 **The one fact to memorise: quantile binning gives you *equal-sized* bins.** That's the whole distinction.

---

## 10.2 Transforming

> **Apply a mathematical function to a feature to make it better suited to your algorithm.**

### Why — models struggle with non-linear data

If a feature has an **exponential trend**, applying a **logarithm** can straighten it into something linear that the model can actually learn.

```
   Raw feature x  (exponential curve)      After ln(x)  (straight line)
       │        ╱                              │      ╱
       │      ╱                                │    ╱
       │   ╱                                   │  ╱
       │╱                                      │╱
       └──────────────                         └──────────────
   hard for a model to fit              much easier to fit
```

> 🧠 **Same idea you've seen twice already:** the log transform in Part 4, and taking the log of IDF in Part 5. When data is exponentially distributed, **take the log**.

### ⭐ The YouTube example

YouTube published a paper on how their recommendations work. In their feature engineering:

> **For any numeric feature `x` — e.g. "how long since you watched this video" — they also feed in `x²` and `√x`.**

| Fed into the model | Lets it learn |
|---|---|
| `x` | linear relationships |
| `x²` | **super-linear** trends (growing faster than linear) |
| `√x` | **sub-linear** trends (growing slower than linear) |

> 🔑 **The key insight: they're not *replacing* the feature — they're *creating new features* alongside it.** The original `x` is still there. And it measurably improved their results.

> ⚠️ **But remember the curse of dimensionality (Part 4).** Adding `x²` and `√x` triples your feature count. Feature engineering is **the balance between just enough information and too much.**

---

## 10.3 ⭐⭐ One-hot encoding

> **Create one "bucket" per category. Put a `1` in the bucket for the category that applies, and `0` everywhere else.**

> 🚨 **The instructor says directly: "that is probably something you'll see on the exam."**

### The handwriting example

Recognising handwritten digits **0–9**. The image shows an **8**:

```
   category:   0    1    2    3    4    5    6    7    8    9
               ─    ─    ─    ─    ─    ─    ─    ─    ─    ─
   encoded:    0    0    0    0    0    0    0    0    1    0
                                                      ↑
                                        the ONE marks "this is an 8"
```

**Other examples:**

```
   the digit 0  →  1 0 0 0 0 0 0 0 0 0   ← first slot
   the digit 1  →  0 1 0 0 0 0 0 0 0 0   ← second slot
   the digit 8  →  0 0 0 0 0 0 0 0 1 0   ← ninth slot
```

> 📌 **Counting starts at 0**, so the digit `8` lands in the **ninth slot**. Exactly one `1`, everything else `0` — hence "one hot".

### 🔑 Why deep learning needs this

> **Neurons are either activated or not — on or off.**

You **cannot** feed the number `8` into an input neuron and expect it to mean "the category eight". The model would treat 8 as *bigger than* 1, implying an ordering that doesn't exist between categories.

> **So one label becomes ten input neurons, and exactly one of them fires.**

---

## 10.4 ⭐ Scaling and normalising

> **Most models need their features scaled to comparable ranges.** Many also prefer data **normally distributed around zero** — especially **deep learning / neural networks**.

### 🚨 Why it matters — the magnitude problem

**Predicting something from `income` and `age`:**

```
   income:  50,000      ← huge numbers
   age:     30          ← small numbers
```

Without scaling, **income dominates the model purely because its numbers are bigger** — not because it's more important. The model becomes badly skewed.

**After scaling both to a comparable range (say 0–1), each feature gets to matter on its merits.**

### Who cares and who doesn't

| Model type | Sensitive to scale? |
|---|---|
| Neural networks / deep learning | ✅ **Very** |
| Most algorithms | ✅ Yes |
| 📌 **Decision trees** | ❌ **Not really** — a known exception |

### Tooling

**scikit-learn's preprocessing module** — **`MinMaxScaler`** does it for you in one line.

### 🚨 The trap: remember to scale back

> **If your model predicts a *number* (not a category), you must apply the scaling in REVERSE to the output.**

```
   income 50,000  ──scale──→  0.62  ──→  MODEL  ──→  0.71
                                                      │
                                              ⚠️ this is NOT a salary
                                                      │
                                           ──inverse scale──→  57,000 ✅
```

> **Forget this and your predictions are meaningless numbers between 0 and 1.**

---

## 10.5 Shuffling

> **Randomise the order of your training data.**

### Why

> **The order in which data was collected can leave a residual signal in it** — and the model will pick up on that accidental pattern.

**Example:** if your dataset was collected store-by-store, and store A was recorded first, then "early rows" secretly means "store A". The model may learn the collection order instead of anything real.

> 💡 **The instructor's point: there are many stories of a model giving terrible results, and *just shuffling the input* fixing it.** Cheap to do, easy to forget.

---

## 10.6 ⚠️ Where the lecture oversimplifies

Three clarifications. **Answer the exam as taught.**

**1. One-hot labels go to the OUTPUT layer, not the input neurons.**

The lecture says the one-hot label "is going to be fed into ten different **input** neurons." For handwriting recognition that's backwards:

```
   INPUT layer    ← the image pixels (784 neurons for 28×28 MNIST)
        ↓
   hidden layers
        ↓
   OUTPUT layer   ← 10 neurons, one per digit — THIS is where
                    the one-hot label is compared against
```

> **The label is the thing being predicted**, so it belongs at the output. One-hot encoding *is* used on input features too — just for **categorical input columns** like `city` or `payment_type`, not for the label.
>
> 📌 The *mechanism* he describes (one slot per category, exactly one `1`) is completely correct. Only the placement is off.

**2. MinMaxScaler does not give you "normally distributed around zero".**

The lecture mentions both ideas together, but they're two different transforms:

| Tool | Output | Use when |
|---|---|---|
| **`MinMaxScaler`** | Squeezes into **[0, 1]** | You want a bounded range |
| **`StandardScaler`** | **Mean 0, standard deviation 1** | 🔑 This is the "centred around zero" one |

> 🚨 **And neither one changes the *shape* of your distribution.** Scaling moves and stretches the data; it cannot turn a skewed distribution into a normal one. For that you need a **transform** (log, Box-Cox, `QuantileTransformer`) — section 10.2, not 10.4. The lecture blurs scaling and normalising into one idea; they're related but distinct.

**3. One-hot encoding runs straight into the curse of dimensionality.**

Ten digits is fine. But one-hot encoding a column with **50,000 distinct product IDs creates 50,000 columns** — exactly the sparse, high-dimensional problem from Part 4.

> **What's used instead for high-cardinality categories: embeddings** — a learned dense vector of maybe 50 dimensions instead of 50,000 sparse ones. (The same YouTube paper he cites uses embeddings heavily.) Not needed for the exam, but it's why one-hot isn't the universal answer in real systems.

---

## 10.7 Quick decision guide

```
  Situation                                     →  Technique
  ────────────────────────────────────────────────────────────────────
  Numbers → categories, by range                →  binning
  Need EQUAL numbers of samples per bin         →  ⭐ quantile binning
  Imprecise measurements                        →  binning (the legitimate reason)
  Exponential / skewed feature                  →  log transform
  Suspect non-linear trends                     →  add x² and √x as NEW features
  Category fed into a neural network            →  ⭐⭐ one-hot encoding
  Features have wildly different magnitudes     →  scale / normalise (MinMaxScaler)
  Model predicts a number, output looks wrong   →  🚨 you forgot to inverse-scale
  Model performs oddly for no clear reason      →  shuffle the training data
  Using decision trees                          →  scaling matters much less
```

## 10.8 Relevance for an AI-oriented DevOps engineer

| | |
|---|---|
| 🛠️ **Job** | **Scaling is a classic production bug source.** The scaler fitted at training time must be **saved and reused at inference** — if training and serving scale differently, predictions silently go wrong. That's *train/serve skew*, and it's an artefact-versioning problem: exactly your territory |
| 🛠️ **Job** | 🚨 **The inverse-scaling trap is a real incident pattern** — a model "works" but returns values between 0 and 1 because the reverse transform was dropped from the serving path |
| 🛠️ **Job** | **Shuffling belongs in the pipeline**, and ordering artefacts come from *how data was collected* — i.e. from your ingestion design |
| 🧠 **Context** | Knowing **why** one-hot encoding exists (neurons are on/off; `8` isn't "greater than" `1` as a category) so preprocessing steps in a pipeline aren't a black box to you |
| 📝 **Exam** | **One-hot encoding** (he flags it explicitly), **quantile binning = equal-sized bins**, and **decision trees being the scale-insensitive exception** |

---
---

# 11. Tokenization & Text Preprocessing for AI

> **This lecture shifts from classic ML to AI/LLM engineering.** Same underlying idea as Part 10's encoding — models need numbers, not words — but the mechanics are different.

## 11.1 What tokenization is

> **Tokenization = converting text into numbers a model can process.**

Under the hood, models do maths. They cannot operate on the word `"patient"`. So natural language has to become numbers first.

```
   "Patient shows signs of afib"
              │
              ▼  TOKENIZER
   ["Patient", " shows", " signs", " of", " a", "fib"]
              │
              ▼  each token → an ID
   [34958, 2342, 11021, 315, 264, random]
              │
              ▼  each ID → an EMBEDDING VECTOR
   [[0.21, -0.88, …], [0.04, 0.33, …], …]
       ↑ a vector that encodes the token's MEANING
```

## 11.2 ⭐ Tokens are NOT words

**This is the core point of the lecture.**

> **A token can be a whole word, part of a word (a subword), a phrase, or a model-specific unit.**

What matters is **the meaning carried by that word or subword**.

### The `afib` example

In the lecture's sentence, most words map one-to-one — but **`afib` was split into `a` + `fib`**.

```
   intended:   afib  = atrial fibrillation (one medical concept)
   tokenized:  "a"   + "fib"   ← two tokens, each with unrelated meanings
```

> **Why that's a problem:** `a` and `fib` have their own meanings. Splitting a specialised medical term this way can dilute the concept the model is supposed to learn. Ideally **`afib` would be its own token**.

> 🧠 **This is why domain-specific tokenizers exist.** A general tokenizer trained on web text has never seen enough medical jargon to give it dedicated tokens.

## 11.3 ⭐ Why your choice of tokenizer matters

| Consequence | Detail |
|---|---|
| **Model behaviour changes** | Different tokenizers split text differently, which changes what the model sees |
| 💰 **Token count changes** | 🔑 **You are usually billed per token.** A tokenizer that splits your text more aggressively costs more money for the same content |

> 🔑 **The exam-worthy sentence: the tokenizer you choose affects both model behaviour and cost.**

**Rough rule of thumb for English:** ~**1 token ≈ 0.75 words ≈ 4 characters**. Code, non-English text and rare jargon tokenize far less efficiently.

---

## 11.4 Text normalisation and cleaning

The usual text-processing hygiene, plus one item specific to AI:

| Step | What and why |
|---|---|
| **Lowercase** | Normalise case so `Patient` and `patient` aren't treated as unrelated |
| **Remove/handle unwanted characters** | Stray markup, control characters, encoding junk |
| ⭐ **Filter out irrelevant text** | **The AI-specific one** — see below |

### 🔑 Why filtering irrelevant text matters so much for AI

> **Don't clutter the context with things that aren't relevant to the task.** Irrelevant content **confuses the model and throws it off.**

This is different from classic ML, where extra text is mostly noise. With an LLM, irrelevant context **actively degrades the answer** — and you're **paying for every token of it**.

## 11.5 Domain-specific work

| Action | Why |
|---|---|
| **Add training examples for domain quirks** | Specific technology, specific phrasings, specific scenarios your domain uses |
| **Represent underrepresented cases properly** | 🧠 **Same principle as Part 8's unbalanced data** — rare cases need enough representation to be learned |

> ⭐ **The goal, stated plainly: make the training data representative and useful WITHOUT changing its intended meaning.**

That's the balance — normalise it, cut it down to what's needed, tokenize it correctly, **but don't alter what it means**.

## 11.6 How you actually do it on AWS

| Option | Notes |
|---|---|
| **The model does it for you** | Most AI models tokenize under the hood — you often don't touch it |
| **SageMaker Data Wrangler** | 🔑 **Has its own tokenization feature**, plus all the custom transforms from Parts 7–10 |

> 📌 **The instructor's note on exam scope: "the exam is only going to care about the concepts, not the actual console steps."** The SageMaker UI changes often, so memorising click paths is wasted effort.

---

## 11.7 ⚠️ Where the lecture oversimplifies

**1. Don't lowercase text for modern LLMs.**

Lowercasing is standard advice for **classic NLP** (TF-IDF, bag-of-words — Part 5). For modern transformer models it's usually **wrong**:

- Case carries real meaning: **`US` vs `us`**, **`Apple` vs `apple`**, acronyms, proper nouns
- Modern tokenizers are **case-aware** and were **trained on mixed-case text**. Feeding them lowercase input creates a mismatch with their training

```
   bert-base-UNCASED   → lowercases for you (older style)
   bert-base-CASED, GPT, Llama, Claude → case-sensitive, leave text alone
```

> 📌 **For the exam, "normalise to lowercase" is the expected answer.** In real AI work, don't do it unless your model is an uncased one.

**2. The `afib` split isn't really a "tokenization error" you go back and fix.**

The lecture frames it as a mistake to correct. More accurately, it's **inherent to subword tokenization** — that's the design, and it's what lets a fixed vocabulary handle words it has never seen.

**It's also not usually fixable in place.** Your real options:

| Option | Reality |
|---|---|
| Add `afib` to the vocabulary | Requires **resizing embeddings and further training** — the new token starts meaningless |
| Use a **domain-adapted model** | e.g. a clinical/biomedical model whose tokenizer already knows medical terms. **Usually the right answer** |
| Do nothing | Often fine — the model can learn `af` + `##ib` in context from enough examples |

> 🔑 **The lecture's underlying point stands: tokenization quality matters, and domain jargon is where general tokenizers struggle.** Just don't expect to "fix" individual splits by hand.

---

## 11.8 Quick decision guide

```
  Situation                                      →  Answer
  ───────────────────────────────────────────────────────────────────
  Converting text into something a model reads   →  tokenization
  A token is…                                    →  a word, SUBWORD, or phrase
  Tokens become…                                 →  embedding vectors (meaning)
  Costs went up without more content             →  tokenizer choice / token count
  Domain jargon splitting badly                  →  domain-specific tokenizer/model
  Irrelevant text in the prompt                  →  filter it — confuses AI AND costs money
  Rare scenarios handled badly                   →  add representative training examples
  AWS tool for tokenization + transforms         →  ⭐ SageMaker Data Wrangler
```

## 11.9 Relevance for an AI-oriented DevOps engineer

> **This is the most career-relevant lecture in Section 3 for you.** Tokens are the unit of cost, the unit of latency and the unit of capacity in every LLM system you will operate.

| | |
|---|---|
| 🛠️ **Job** | 💰 **Tokens are your billing metric.** Cost forecasting, per-team budgets, rate limits and quota alerts are all token-denominated. "Why did our Bedrock bill double?" is a question that lands on your desk, and the answer is often prompt bloat or a tokenizer change |
| 🛠️ **Job** | **Tokens are your capacity metric.** Context windows are measured in tokens, so request validation, truncation strategy and chunk sizing for RAG are all token budgeting — a sizing problem, like memory limits on a pod |
| 🛠️ **Job** | **Count tokens before you send, not after.** A request that exceeds the context window fails at the provider; validating locally with the right tokenizer turns a paid failure into a cheap one |
| 🛠️ **Job** | **The tokenizer is a versioned artefact**, like the scaler in Part 10. Change the model and the tokenizer changes with it — token counts, costs and truncation behaviour all shift. That belongs in your release notes |
| 🧠 **Context** | Knowing tokens ≠ words explains why non-English text and code cost disproportionately more, and why "limit it to 500 words" is not the same instruction as "limit it to 500 tokens" |
| 📝 **Exam** | **Tokens can be words, subwords or phrases**; **tokens become embeddings**; **tokenizer choice affects behaviour and cost**; **SageMaker Data Wrangler does tokenization**. Concepts only — no console steps |

---
---

## Things to note (Section 3 exam traps)

**Amazon EMR**
- EMR = **managed Hadoop on EC2**, but what matters is what runs on top: **Spark, HBase, Presto, Flink, Hive**.
- **ML relevance:** use EMR when a dataset is **too big to prepare on one machine** — it distributes preprocessing across a cluster before training.
- **Three node types:** Master (coordinates, always exactly one), Core (**tasks + HDFS storage**), Task (**tasks only, no storage, optional**).
- 🔑 **Task nodes = the Spot instance answer.** They hold no HDFS data, so removing them is harmless. Cue: "reduce cost of extra compute capacity".
- A **single-node cluster** (master only) is valid.
- **Transient = auto-terminates after defined steps (saves money).** **Long-running = manual termination, for ad-hoc work.**
- 🔑 **EMRFS lets you use S3 in place of HDFS.** This is *the* EMR storage fact.
- **HDFS is faster but ephemeral** — terminating the cluster destroys the data. **S3/EMRFS persists.**
- **HDFS default block size = 128 MB.**
- EMR **auto-replaces a failed core node**; you can **resize core nodes on a running cluster**.
- Billing = **per hour + EC2 charges underneath**.
- Compare with **AWS Glue**: Glue is **serverless** and the answer for *"least operational overhead"*. EMR is the answer when you need **control, specific frameworks (Spark/Hive/Presto/HBase), or Spot-based cost savings at scale**.

**EMR Serverless**
- 🔑 The problem it solves: **you can't predict Spark capacity, and guessing too small makes jobs fail with out-of-memory halfway through.** EMR Serverless provisions it for you.
- 🚨 **It does NOT stop you being billed for forgetting.** You must explicitly **delete the application** — an idle application still costs money. Very likely trap.
- Lifecycle is **manual**: `create` → `start` → `stop` → **`delete`**. Nothing happens automatically.
- It is **not fully serverless like Lambda** — you still configure executors, drivers and Spark parameters. What you *don't* know is **how many** nodes and **where** they are.
- 🔑 **Spark adds 10% memory overhead** — request **at least 10% more memory** than the job needs. The instructor flagged this as exam-likely.
- **Pre-initialized capacity** = a starting hint for demanding jobs. **Maximum capacity** = a safety net against runaway cost.
- Needs **two IAM pieces**: the user (CLI) and a **job execution role** with access to S3 scripts/data, **Glue** (Spark SQL metadata) and **KMS**.
- Runs in **one region, across multiple AZs**.
- Scripts, data, output and logs all live in **S3**.
- Force HTTPS to S3 with the **`aws:SecureTransport`** policy condition.
- 📅 The lecture says **CLI only** — that was true at recording time but has since changed. Don't memorise it.

**EMR on EKS**
- Run **Spark on Kubernetes (EKS)** without provisioning clusters, fully managed by EMR.
- 🔑 The main advantage: **share resources between Spark and your other Kubernetes applications** → better hardware utilisation → **lower cost**.
- Supports **multiple Spark versions side by side**.
- EMR **packages the workload into a container**, deploys it on EKS, and manages **scaling, logging and monitoring**.
- Cue: question mentions an **existing Kubernetes/EKS environment** + Spark → **EMR on EKS**.

**Hadoop**
- Hadoop = **HDFS + YARN + MapReduce**, on top of **Hadoop Core/Common**.
- **YARN = Yet Another Resource Negotiator**, added in **Hadoop 2.0**. 🔑 It's what allows **frameworks other than MapReduce** (i.e. Spark) to run on Hadoop.
- **Mapper = transform/extract. Reducer = aggregate/distil.** Don't swap them.
- HDFS is good for **caching intermediate results** and **random I/O** workloads — and is still **ephemeral**.
- **MapReduce is largely obsolete; Spark replaced it.**

**Apache Spark**
- 🔑 Spark is fast because of **in-memory caching** and a **Directed Acyclic Graph (DAG)** that schedules dependencies intelligently.
- ⚠️ **Spark is NOT for OLTP or plain batch jobs.** Classic distractor.
- APIs: **Java, Scala, Python, R**.
- Architecture: **Driver program (SparkContext) → Cluster manager (YARN or Spark's own) → Executors on nodes.**
- **RDD = Resilient Distributed Dataset**, the low-level structure. **DataFrames/Datasets have largely replaced RDDs** in modern Spark.
- **Spark SQL** = up to **100× faster than MapReduce**, cost-based optimiser, columnar storage; reads **JDBC, ODBC, JSON, HDFS, Hive, ORC, Parquet**; can use **HiveQL**.
- **Spark Streaming** uses **mini-batches**, so **the same code works for batch and streaming**. Structured Streaming = an **unbounded, ever-growing table** you query with **time windows**.
- Spark Streaming ingests from **Kafka, Flume, HDFS, Twitter, ZeroMQ — and Kinesis** (via the **KCL**).
- ⚠️ **GraphX = computer-science graphs (nodes/edges, social networks), NOT charts.** Charts are QuickSight.

**Spark MLlib** ⭐
- 🔑 The whole point: **ML algorithms reimplemented to run distributed across a cluster.** scikit-learn runs on **one machine**; MLlib runs on **many**.
- Cue: **"train a model on a dataset too large for one machine"** → **Spark MLlib on EMR**.
- Know the algorithm list: **logistic regression, Naïve Bayes, decision trees, regression, ALS (recommendations), K-Means, LDA (topic modelling), SVD, PCA**.
- **ALS = the recommender.** **LDA = topic modelling.** These two pairings are commonly tested.
- MLlib also provides **pipelines, feature transformation and persistence**.
- **Spark integrates with SageMaker** (covered later in the course).

**Feature Engineering** ⭐
- **Feature = an attribute/column you train on.** Feature engineering = **select, transform, repair (missing data), and create** features.
- 🔑 **More features is NOT better.** This is the **curse of dimensionality** — the single most testable idea here.
- Two harms from too many dimensions: **① data becomes sparse** (points no longer sit near each other, so patterns vanish) and **② training cost explodes** (a neural net gets very wide and deep and struggles to converge).
- Cue: **"high dimensionality" / "too many features" / "reduce dimensions"** → **PCA**.
- 🔑 **PCA and K-Means are both UNSUPERVISED** — no labels needed. Expect this to be tested directly.
- ⚠️ **PCA's output components are artificial and cannot be labelled.** They capture the essence of the original features, not any one of them.
- PCA is the **principled** method; manual feature selection by domain knowledge is the **experience-based** one. Both are valid answers depending on wording.
- Transformation cues: **different numeric ranges → scale/normalise**; **text/category → encode**; **skewed distribution → log transform**; **two related columns → combine into one** (reduces dimensionality).
- Missing data handling is part of feature engineering and **directly affects model quality** — it is never "just drop the rows" by default.
- 📌 The exam leans on this domain **deliberately**, to favour candidates with hands-on experience.

**TF-IDF & N-grams** ⭐
- **TF-IDF = Term Frequency ÷ Document Frequency.** High TF (common in *this* doc) + low DF (rare *everywhere else*) = **a relevant term**.
- "Inverse" just means **dividing by DF = multiplying by 1/DF**. Same maths.
- Common words like **"the", "a", "and"** get crushed by a **high document frequency** — that's the whole mechanism.
- ⚠️ Use the **log of IDF**, because **word frequencies are distributed exponentially**. Expect "why do we take the log?" as a question.
- 🔑 **TF-IDF is a bag-of-words method** — **word order and relationships are ignored**. Known weakness.
- Other weaknesses: **synonyms, tenses, abbreviations, misspellings**. Capitalisation is handled by **lowercasing**.
- 🔑 **N-grams are the fix for bag-of-words.** Unigram = 1 word, **bigram = 2 adjacent words**, trigram = 3. A sentence of *W* words yields **W − N + 1** n-grams.
- 🚨 **Matrix dimensions — AWS's own sample questions test this.** **Rows = documents. Columns = unique terms (unigrams + bigrams, DEDUPLICATED across the whole corpus).**
- Memorise the worked example: `I love certification exams` + `I love puppies` → **5 unique unigrams + 4 unique bigrams = 9 terms** → matrix is **2 × 9**. Terms shared between documents are counted **once**.
- Search engine using TF-IDF: **precompute all scores offline**, then at query time **sort documents by score** for the search term.
- 🔑 Why Spark/EMR: computing TF-IDF across a huge corpus is a **preprocessing-at-scale** problem, too big for one machine.

**EMR Studio lab**
- ⭐ **The hierarchy: EMR Studio → Workspace → EMR Serverless application.** Studio is the shared IDE, **Workspace is the modern name for the EMR Notebook**, and the serverless application is the compute.
- **EMR Studio has collaboration features** — multiple people share one Studio.
- 💡 Notebooks on EMR **used to need an SSH tunnel** to a cluster node. Studio removed that.
- 🚨 **Must run as an IAM user, not root.** Studio auto-attaches the IAM permissions the serverless app needs, and **cannot do that for the root user**.
- To use an S3 bucket other than the auto-created one you need **both** a **network path (VPC → S3)** and **IAM permissions**. Missing either one fails.
- 🔑 **The preprocessing pipeline: load → name columns → check nulls → drop nulls → Tokenizer → HashingTF → IDF.** Know the order.
- **Tokenizer** splits text into words. **HashingTF** maps words to numbers *and* gives you **TF only**. **IDF** completes the TF-IDF score. 📌 HashingTF alone is **not** TF-IDF — likely distractor.
- 🔑 **TF-IDF needs numbers, not words** — hence tokenizing and hashing. Output is stored as a **sparse vector** (most entries are zero).
- At query time you must hash the search term with the **same model**, then sort documents by that term's score.
- **1 null/corrupt record out of many → drop it.** The decision depends on *how much* data is missing, not on a fixed rule.
- 🚨 **Cleanup order (innermost first): stop + delete the serverless application → delete the workspace → delete the studio.** You cannot delete an application that is only *stopped-pending*, and **stopping is not deleting** — idle resources still bill.

**Imputing Missing Data** ⭐
- 🚨 **The single biggest heuristic: if asked for the BEST way to impute, it is almost never "mean replacement" and almost never "drop the rows".** Both are designed distractors.
- **Mean replacement takes the mean of the COLUMN**, never the row. Pros: fast, preserves the overall mean and the sample size.
- ⚠️ **Outliers/skew → use the MEDIAN instead of the mean.** Classic example: incomes skewed by a few billionaires.
- 🔑 **Mean replacement's fatal flaw: it works only column-by-column, so it misses correlations between features.** Memorable example: it will claim a **10-year-old earns $50,000**.
- **Mean replacement doesn't work on categorical data.** The nearest equivalent is the **most frequent value (mode)**.
- 🚨 **Dropping rows risks BIAS.** If missingness correlates with something — e.g. **very high and very low earners are likeliest to hide their income** — dropping silently deletes whole groups. Ask: *is the missingness random, or patterned?*
- Dropping is acceptable only when you have **plenty of data**, **few affected rows**, and no bias risk (like the one corrupt record in the Part 6 lab).
- **Substituting a similar field** (copy the review summary into the blank full-text review) beats dropping and costs nothing.
- 🔑 **KNN = find the K most similar rows and average their value.** Its advantage over mean replacement: **it uses relationships between features**. Best for **numerical** data; categorical is possible via **Hamming distance** but is not its strength.
- 🔑 **Deep learning is the choice for CATEGORICAL imputation** — neural networks excel at categorisation. Downside: complex, lots of tuning and compute.
- **Multiple regression** on the other features also works and can capture linear or non-linear relationships.
- ⭐ **MICE = Multiple Imputation by Chained Equations = the state of the art.** 📌 If MICE appears as an option for "best way to impute missing data", it is very likely correct.
- 🏆 **The real best answer is "get more/better data."** Imputation only papers over a gap you couldn't close.

**Handling Unbalanced Data** ⭐
- 🚨 **"Positive" = the thing you're testing for, NOT something good.** In fraud detection, **fraud is the positive case**. Don't let moral wording confuse you.
- The core problem: with a **0.01% fraud rate**, a model can predict "not fraud" every time and claim **99.99% accuracy** while detecting nothing. 🔑 **High accuracy can hide a useless model.**
- 📌 Mainly a problem with **neural networks**.
- **Oversampling** = **duplicate** minority rows at random. Crude, but it genuinely works with neural networks.
- **Undersampling** = **delete** majority rows. ⚠️ **Usually the wrong answer — you're throwing information away.** Defensible only as a **scaling workaround**, and even then **adding compute/clustering is the better fix**.
- ⭐ **SMOTE = Synthetic Minority Over-sampling TEchnique.** It **generates new** minority samples by running **KNN** on each minority sample and taking the **mean of its neighbours** — and it also undersamples the majority class.
- 🔑 **SMOTE beats plain oversampling** because the new rows are *fabricated but grounded in real data*, not identical copies. If SMOTE is an option for unbalanced data, it's very likely correct.
- 🧠 **KNN shows up twice**: imputation (Part 7) and SMOTE (Part 8). Same idea — find similar rows, average them.
- **Threshold adjustment** is a separate lever: models output a **probability**, and you pick the cut-off.
- 🔑 **RAISE threshold → fewer false positives, more false negatives. LOWER threshold → more false positives, fewer false negatives.** You can never improve both.
- 🚨 The decision rests on **the relative cost of a false positive vs a false negative** — a business judgement. For fraud, missing real fraud usually costs more than a false alarm.

**Handling Outliers** ⭐
- **Variance = σ² = the average of the squared differences from the mean.** **Standard deviation = σ = √variance.** 🔑 That's why variance is written *sigma squared*.
- Differences are **squared** so that **negatives don't cancel positives** and so that **outliers are amplified**.
- Worked example to recognise: `1, 4, 5, 4, 8` → mean **4.4**, variance **5.04**, σ **2.24** → **1 and 8 are the outliers**.
- 🔑 **Outliers are identified by how many standard deviations they sit from the mean** — but **the cut-off (1σ, 2σ, 3σ) is a judgement call**, not a rule.
- **Box-and-whisker plots define an outlier as beyond 1.5 × the interquartile range (IQR).** Memorise the **1.5**.
- ⭐⭐ **Random Cut Forest = AWS's outlier/anomaly detection algorithm**, found in **QuickSight, Kinesis Data Analytics and SageMaker**. 🚨 The instructor says AWS is "really proud" of it — **if RCF is an option on an anomaly-detection question, it's very likely the answer.**
- 🔑 **Remove outliers only when they're inconsistent with what you're modelling** — bots and malicious traffic in web logs, or power users who'd dominate a recommender.
- 🚨 **Do NOT remove outliers just to make numbers look nicer.** If someone asked for the **mean** US income, the billionaires belong in it. If they wanted a figure outliers can't skew, they'd have asked for the **median**.
- 📌 In the demo, the reject-outliers function centred on the **median**, not the mean — because the mean is itself distorted by the outlier you're hunting.

**Binning, Transforming, Encoding, Scaling, Shuffling** ⭐
- **Binning = numerical → categorical by range** (ages 20–29 → "20s").
- 🔑 **The only legitimate reason to bin is uncertainty/error in the measurement.** Binning to suit a categorical model **throws information away**.
- ⭐ **Quantile binning = bins with an EQUAL NUMBER of samples**, based on position in the distribution. That one fact is the whole question.
- **Transforming** = apply a function to a feature. **Exponential trend → log transform** to make it linear. (Third time this idea appears: Parts 4, 5, 10.)
- 🔑 **The YouTube paper example: for a numeric feature `x` they also feed in `x²` and `√x`**, to capture **super-linear** and **sub-linear** trends. Note they **add** features rather than replace — at the cost of more dimensions.
- ⭐⭐ **One-hot encoding — the instructor says you will probably see it on the exam.** One bucket per category, a **single `1`**, zeros everywhere else. Digit `8` out of 0–9 → `0 0 0 0 0 0 0 0 1 0` (the **ninth** slot, since counting starts at 0).
- 🔑 **Why one-hot: neurons are on/off**, and raw category numbers would wrongly imply an ordering (8 > 1).
- **Scaling/normalising:** most models need comparable ranges, and neural networks prefer data **normally distributed around zero**. Without it, **large-magnitude features (income 50,000) dominate small ones (age 30)** for no good reason.
- 📌 **Decision trees are the exception — they don't really care about scale.**
- **`MinMaxScaler`** in scikit-learn's **preprocessing** module is the standard tool.
- 🚨 **If the model predicts a NUMBER, you must reverse the scaling on the output** or the prediction is meaningless.
- **Shuffling** removes any **residual signal from the order in which data was collected**. Cheap, easy to forget, and has rescued genuinely bad models.

**Tokenization & Text Preprocessing for AI** ⭐
- **Tokenization = turning text into numbers** a model can process. Models do maths, not words.
- 🔑 **A token is NOT a word.** It can be a **word, a subword, a phrase, or a model-specific unit** — whatever carries the meaning. This is the single most testable line.
- **Tokens are converted into embedding vectors** that encode the token's meaning.
- Memorable example: **`afib` split into `a` + `fib`** — two tokens with unrelated meanings, when it should have been one medical concept. Domain jargon is where general tokenizers struggle.
- 🔑 **Your choice of tokenizer changes (a) model behaviour and (b) the token count — and you are billed per token.** Both halves matter.
- Text prep: **lowercase**, **remove/handle unwanted characters**, and ⭐ **filter out irrelevant text** — irrelevant context **confuses the AI** (and costs money).
- Domain work: **add training examples for domain quirks**, and make sure **underrepresented cases are represented** (same principle as unbalanced data in Part 8).
- ⭐ **The stated goal: make training data representative and useful WITHOUT changing its intended meaning.**
- **SageMaker Data Wrangler has a tokenization feature**, plus the other custom transforms. Most AI models also tokenize under the hood.
- 📌 **The exam tests concepts, not console steps** — the instructor says so directly, since the SageMaker UI changes often.
- ⚠️ *Real-world caveat (not the exam answer):* **don't lowercase text for modern LLMs** — case carries meaning and modern tokenizers are case-aware.
- **Zeppelin** = interactive Spark notebook in a browser, with Spark SQL and matplotlib/seaborn visualisation.
