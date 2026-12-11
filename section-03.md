# Section 3 – Data Transformation, Integrity, and Feature Engineering

**Parts in this section**
1. [Amazon EMR](#1-amazon-emr) — managed Hadoop/Spark clusters, node types, storage
2. [EMR Serverless & EMR on EKS](#2-emr-serverless--emr-on-eks) — automatic capacity, lifecycle, Kubernetes
3. [Hadoop and Apache Spark](#3-hadoop-and-apache-spark) — HDFS/YARN/MapReduce, Spark components, **MLlib**
4. [Feature Engineering & the Curse of Dimensionality](#4-feature-engineering--the-curse-of-dimensionality) — what features are, why fewer is better, PCA & K-Means
5. [TF-IDF and N-grams](#5-tf-idf-and-n-grams) — term relevance, the TF-IDF matrix, unigrams/bigrams, Spark on EMR
6. [Lab — TF-IDF on EMR Studio with PySpark](#6-lab--tf-idf-on-emr-studio-with-pyspark) — EMR Studio hierarchy, the Spark ML pipeline, cleanup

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
- **Zeppelin** = interactive Spark notebook in a browser, with Spark SQL and matplotlib/seaborn visualisation.
