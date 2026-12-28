# Section 3 – Data Transformation, Integrity, and Feature Engineering

**Parts in this section**
1. [Amazon EMR](#1-amazon-emr) — managed Hadoop and Spark clusters, node types, storage
2. [EMR Serverless & EMR on EKS](#2-emr-serverless--emr-on-eks) — automatic capacity, lifecycle, Kubernetes
3. [Hadoop and Apache Spark](#3-hadoop-and-apache-spark) — HDFS, YARN, MapReduce, Spark parts, **MLlib**
4. [Feature Engineering & the Curse of Dimensionality](#4-feature-engineering--the-curse-of-dimensionality) — what features are, why fewer is better, PCA and K-Means
5. [TF-IDF and N-grams](#5-tf-idf-and-n-grams) — how important a word is, the TF-IDF matrix, unigrams and bigrams
6. [Lab — TF-IDF on EMR Studio with PySpark](#6-lab--tf-idf-on-emr-studio-with-pyspark) — EMR Studio layers, the Spark steps, cleanup
7. [Imputing Missing Data](#7-imputing-missing-data) — mean, dropping rows, KNN, deep learning, **MICE**
8. [Handling Unbalanced Data](#8-handling-unbalanced-data) — oversampling, undersampling, **SMOTE**, thresholds
9. [Handling Outliers](#9-handling-outliers) — variance, standard deviation, IQR, **Random Cut Forest**
10. [Binning, Transforming, Encoding, Scaling, Shuffling](#10-binning-transforming-encoding-scaling-shuffling) — the rest of the feature engineering tools
11. [Tokenization & Text Preprocessing for AI](#11-tokenization--text-preprocessing-for-ai) — tokens vs words, embeddings, token cost, Data Wrangler
12. [Data Masking and Anonymization](#12-data-masking-and-anonymization) — hiding PII, shuffling, encryption, hashing
13. [Validating Training Data for AI Models](#13-validating-training-data-for-ai-models) — JSONL format, bad data, hallucinations, Guardrails

> ⚠️ **Note:** Part 12 comes from the course **security section**, not this one. Move it later if you want it kept separate.

> These notes cover only the lectures I did not already know. So the part numbers are mine, not the course lecture numbers.
> Related reference files: [01-data-preparation.md](01-data-preparation.md), [02-feature-engineering.md](02-feature-engineering.md)

---
---

# 1. Amazon EMR

**EMR means Elastic MapReduce.**

> ⚠️ **The name is confusing.** MapReduce itself is old and not used much now. EMR gives you much more than that. The useful parts are the tools that run **on top of** Hadoop.

## 1.1 What EMR is

> **EMR is a managed Hadoop system that runs on EC2 machines.**

AWS installs and runs Hadoop for you. These tools come pre-installed:

| Tool | What it does |
|---|---|
| **Spark** | The main one. Fast processing across many machines |
| **HBase** | A NoSQL database on Hadoop |
| **Presto** | Runs SQL queries across many machines |
| **Flink** | Processes streaming data |
| **Hive** | Lets you query Hadoop data using SQL-like commands |
| Hadoop + MapReduce | The base layer everything sits on |

**EMR Notebook** is like a Jupyter notebook. It runs on your EMR cluster and connects to several AWS services.

## 1.2 ⭐ Why EMR matters for machine learning

> You have a very large dataset. You need to clean it, scale it or normalise it **before** training a model. **EMR splits that work across many machines.**

One machine is not enough for very large data. A cluster can prepare the data **in parallel**. That is the job EMR does in a machine learning pipeline.

---

## 1.3 The three node types

A **cluster** is a group of EC2 machines. Each machine is called a **node**. Each node has a **type**, which is its job in the cluster.

```
            ┌─────────────────────────────────────┐
            │   MASTER NODE (also called leader)  │
            │   it is the boss                    │
            │   • gives out data and tasks        │
            │   • tracks if tasks finished        │
            │   • watches cluster health          │
            └──────────────┬──────────────────────┘
                           │
          ┌────────────────┴────────────────┐
          ▼                                 ▼
  ┌─────────────────┐              ┌──────────────────┐
  │  CORE NODES     │              │  TASK NODES      │
  │  run tasks      │              │  run tasks ONLY  │
  │  AND store data │              │  store NOTHING   │
  │  on HDFS        │              │  OPTIONAL        │
  └─────────────────┘              └──────────────────┘
```

| Node type | Runs tasks? | Stores data on HDFS? | Needed? |
|---|---|---|---|
| **Master / Leader** | It manages the others | No | ✅ **Every cluster has one** |
| **Core** | ✅ Yes | ✅ Yes | ✅ At least one, if you have more than one node |
| **Task** | ✅ Yes | ❌ No | ❌ **Optional** |

**Master node.** Every cluster has exactly one. If the work is small, you can run a **single node cluster** with only a master.

**Core nodes.** They run tasks **and** store data on **HDFS**.

**Task nodes.** They run tasks but store no data.

### 🔑 Why task nodes are useful: the Spot instance trick

Task nodes do not store any data. So if you remove one, no data is lost. You can **add and remove them any time**.

> **This makes task nodes a good match for Spot instances.** Spot instances are cheap, but AWS can take them away at any time. That is fine here, because task nodes hold no data.

If a question asks how to **lower the cost** of extra computing power, the answer is usually: **use Spot instances for task nodes.**

---

## 1.4 Transient and long-running clusters

| | **Transient cluster** | **Long-running cluster** |
|---|---|---|
| When does it stop? | **It stops by itself** after all the steps finish | It runs until **you stop it** |
| Use it when | You have a **fixed list of steps** that you repeat | You want to **explore data** and try things |
| Why | **It saves money.** You do not pay for an idle cluster | You do not know in advance what you want to do |

**A normal transient cluster does this:**
```
load the data  →  process it  →  save the output  →  shut down
```

**Two ways to give work to a cluster:**
- **Log in to the master node** over EC2 and run jobs from the terminal
- **Submit a list of steps** in the AWS console, and they run in order

---

## 1.5 Which AWS services EMR works with

| Service | What it does here |
|---|---|
| **EC2** | The machines that the nodes run on |
| **VPC** | Runs the cluster inside your own network |
| **S3** | Stores the input and output data **instead of HDFS** |
| **CloudWatch** | Watches how the cluster performs. You can set alarms on each node |
| **IAM** | Controls who can use the cluster |
| **CloudTrail** | Keeps a record of who did what |
| **AWS Data Pipeline** | Starts clusters on a schedule and runs a fixed list of steps |

---

## 1.6 ⭐ Storage on EMR

### HDFS — Hadoop Distributed File System (the default)

- It spreads the data **across all the machines** in the cluster
- It keeps **several copies on different machines**. If one machine dies, the data is still safe
- Every file is split into **blocks** and spread around
- **Default block size is 128 MB**

| ✅ Good | ❌ Bad |
|---|---|
| **Much faster.** The data sits on the same machine that processes it, so nothing travels over the network | **The data is temporary.** When you shut down the cluster, **the data is gone** |

> **A clever thing Hadoop does:** it tries to run the code **on the same machine where the data already is**. The data does not have to move. This is why HDFS is fast.

### EMRFS — using S3 instead of HDFS

> 🔑 **The most important EMR storage fact: you can use S3 in place of HDFS.**

**EMRFS** lets EMR read and write S3 as if S3 were HDFS. It is still fast.

- The data **stays safe after you shut down the cluster**. That is the main reason to use it
- There is an optional **consistent view** setting. It can use **DynamoDB** to keep track of consistency

### The other two options

| Storage | When you use it |
|---|---|
| **Local file system** | Temporary and only on one machine. Useful on the master node for holding files for a short time |
| **EBS for HDFS** | You can put HDFS on top of **Elastic Block Store** |

### Storage summary

| | **HDFS** | **EMRFS (S3)** |
|---|---|---|
| Speed | **Faster.** Data is on the same machine | Fast, but it travels over the network |
| Does the data survive shutdown? | ❌ **No** | ✅ **Yes** |
| Block size | 128 MB by default | Not applicable |

---

## 1.7 Cost and resizing

| Topic | Detail |
|---|---|
| **Billing** | You pay **per hour**, plus the normal **EC2 cost** underneath |
| **If a core node fails** | EMR **replaces it automatically**. You do not have to do anything |
| **Task nodes** | You can **add and remove them while the cluster runs**. Good for Spot instances |
| **Core nodes** | You can **change how many you have while the cluster runs** |

---

---
---

# 2. EMR Serverless & EMR on EKS

# Part A — EMR Serverless

## 2.1 The idea

It is the same as EMR, but with **one job removed. You no longer say how much capacity you need.**

> **EMR Serverless works out how many machines the job needs, by itself.**

### 🔑 The real problem it fixes

With Apache Spark, guessing how much capacity you need is hard:

```
You guess too small  →  the job runs out of memory
                     →  IT FAILS HALFWAY THROUGH
                     →  you wasted time and money
                     →  and it is hard to guess right next time either
```

> **That is the pain.** EMR Serverless gives the job the capacity it needs. You can think about your script instead of the machine sizes.

## 2.2 How you use it

1. **Pick the EMR version and the engine** you want: Spark, Hive, or Presto. Same as normal EMR
2. **Send your work as a job run request.** You do not log in to a master node
3. Everything uses **S3**. Your script is in S3, your data is in S3, and the output goes to S3

```
   Your script in S3  ──►  EMR Serverless  ──►  output and logs back to S3
                            (it works out the
                             capacity itself)
```

## 2.3 ⚠️ It is not serverless in the same way as Lambda

> Underneath, you are still running **Spark, Hive or Presto**. Those tools still expect you to know something about worker nodes and drivers.

If you want to tune Spark, you still set things like executor cores, driver cores and memory.

**Here is what actually changes:**

| You still control this | You no longer know or manage this |
|---|---|
| Executor and driver settings | **How many** machines there are |
| Spark submit settings | **Where** those machines are running |

## 2.4 Setting it up

| Step | Detail |
|---|---|
| **1. IAM user** | A user that talks to EMR Serverless through the **AWS CLI** |
| **2. Job execution role** | An IAM role **for the job itself**. It needs access to EMR Serverless, your **script and data in S3**, **Glue** (for Spark SQL table information), and any **KMS keys** |
| **3. Create the application** | Choose Spark, Hive, and so on |
| **4. Send the job** | Point an EMR job request at your script |

> 📅 **This part of the lecture is old:** it says you can only use the **CLI**, with no console or SDK. The instructor expected that to change, and it did. Do not learn "CLI only" as a current fact.

### What the command looks like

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

Look at what is in there. The **entry point** is your script. The **arguments** say where to write the output. The **Spark submit parameters** set executor cores and driver cores, so you are **still choosing sizes**. The **configuration overrides** do things like send CloudWatch logs to an S3 path.

## 2.5 ⭐ The application lifecycle, and the billing trap

```
   CREATE application ──► (if it fails) ──► it stops by itself
          │
          ▼
      CREATED ──────────► TERMINATE (you can stop here if you want)
          │
          ▼
       START ──► RUNNING ──► it succeeds ──┐
          ▲                  it fails    ──┤
          │                                ▼
          └──── run again ◄──────── STOPPED ──► TERMINATE / DELETE
```

**None of this happens on its own.** You must run each command yourself: `create application`, `start application`, `stop application`, and **`delete application`** when you have finished.

> 🚨 **The trap the instructor warns about.** People think "serverless" means you cannot forget to shut things down. **That is wrong.**
>
> **If you forget to delete the application, you keep paying. Even when it is sitting idle and doing nothing.**
>
> EMR Serverless manages *capacity* for you. It does **not** manage your *resources* for you.

*(For your own AWS account: treat it like a normal EMR cluster. Delete the application when you finish.)*

## 2.6 Pre-initialized capacity

You can give EMR Serverless a **starting hint**, so it does not begin from zero.

```
initialCapacity:
   DRIVER   →  5 drivers, each with a set vCPU and memory
   EXECUTOR →  50 executors, 4 vCPUs and 8 GB each

maximumCapacity:
   400 vCPUs maximum, 1 TB memory maximum      ← the safety limit
```

| Setting | Why you use it |
|---|---|
| **Pre-initialized capacity** | For a heavy job, start with enough capacity straight away. The job runs smoothly instead of slowly growing from zero |
| **Maximum capacity** | A **safety limit**. It stops a runaway job from using unlimited resources, and unlimited money |

**Even with a starting hint, EMR Serverless still adjusts.** It looks at what the job actually needs, adds workers when they are needed, and removes them when they are not.

### 🔑 The Spark 10% memory rule

> **Spark adds 10% extra memory on top of what you ask for, for drivers and executors.**
> So **ask for at least 10% more memory than the job really needs.**

The instructor says directly that this is the kind of small fact that can appear on the exam.

## 2.7 Region and availability zones

It runs in **one region**, and across **several availability zones**.

## 2.8 Security

Almost the same as normal EMR:

| Area | How it is protected |
|---|---|
| **Data at rest in S3 (through EMRFS)** | Encryption on the server or the client, for example **SSE-KMS** |
| **Data moving between EMR and S3** | **TLS** |
| **Temporary local disks on the machines** | Encrypted |
| **Traffic between driver and executors** | **Encrypted automatically** |
| **Glue Metastore to EMR (for Hive)** | Encrypted while moving, using **TLS** |

> 📌 Worth remembering: you can **force traffic to S3 to use HTTPS** with the **`aws:SecureTransport`** policy condition.

---

# Part B — EMR on EKS

> **This runs EMR, mainly Spark, inside Amazon EKS. EKS is Elastic Kubernetes Service.**

**What you get:** you can run a Spark job on EKS **without building a cluster for it**. EMR still manages everything for you.

```
┌──────────────── EKS CLUSTER ────────────────┐
│                                             │
│  [ Spark app  ]  [ Analytics app ]          │
│  (through EMR    (something                 │
│   on EKS)         completely different)     │
│                                             │
│  [ Spark v3.x ]  [ Spark v2.x ]  ← different│
│                                    versions │
│     Kubernetes SHARES the resources         │
└─────────────────────────────────────────────┘
```

## 2.9 Why you would use it

| Benefit | Detail |
|---|---|
| **Shared resources** | Spark runs next to your **other Kubernetes applications**. The hardware is used better, so **it costs less** |
| **Several Spark versions** | Different versions can run at the same time |
| **Fully managed** | You do not have to set up Spark inside EKS yourself. EMR does it |
| **Kubernetes features** | You get everything Kubernetes gives you, instead of a separate EMR cluster |

## 2.10 What AWS does for you

You pick your **Apache Spark version** and send the work to EKS. Then EMR will:
1. **Put the workload into a container**
2. Give you **ready-made connectors** for other AWS services
3. **Deploy the container** on the EKS cluster
4. **Handle scaling, logging and monitoring**

---
---
# 3. Hadoop and Apache Spark

# Part A — What Hadoop is

Hadoop is **three parts sitting on top of a shared base**. Everything else on an EMR cluster is built on these.

```
        ┌─────────────────────────────────────────┐
        │   MapReduce   │   Spark   │   Hive ...  │  ← tools that process data
        ├─────────────────────────────────────────┤
        │          YARN (resource manager)        │  ← decides who gets what
        ├─────────────────────────────────────────┤
        │          HDFS (file system)             │  ← where the data lives
        ├─────────────────────────────────────────┤
        │     Hadoop Core / Hadoop Common         │  ← shared code and tools
        └─────────────────────────────────────────┘
```

## 3.1 The four layers

| Layer | What it does |
|---|---|
| **Hadoop Core / Common** | The **shared code and tools** everything else needs. It handles the file system, the operating system, Java files and startup scripts |
| **HDFS** | The **file system that spreads data across many machines** |
| **YARN** | **Yet Another Resource Negotiator.** It manages the cluster resources |
| **MapReduce** | The original tool for processing data |

### HDFS (from Part 1, with one new detail)
- It spreads data **across the machines** in the cluster
- It keeps **several copies on different machines**, so nothing is lost if a machine dies
- **The data is gone when the cluster shuts down**
- **It is good for:** holding **temporary results** during MapReduce, and jobs that read and write in **random places** a lot

### YARN — the part that changed everything
> YARN came in **Hadoop 2.0**. Its job is to **manage cluster resources for many different processing tools**, not just one.

🔑 **Why YARN matters:** it lets you run **tools other than MapReduce** on a Hadoop cluster. This is exactly how Spark can run on Hadoop.

### MapReduce
> A tool for processing **huge amounts of data at the same time** across many cheap machines. It keeps working even if a machine fails. The idea came from Google in the early big data days.

You write two kinds of function:

```
   MAP      →  turns data into key-value pairs (temporary results)
               it CHANGES and PULLS OUT the data you need
                           │
                           ▼
   REDUCE   →  takes those temporary results and combines them
               it ADDS THEM UP into the final answer
```

| Function | Its job | Easy way to remember |
|---|---|---|
| **Mapper** | **Change and prepare** the data | *Prepare* |
| **Reducer** | **Combine** it into one answer | *Summarise* |

> This is why MapReduce is linked to **exploring data**. Mappers change and pull out data, and that is what data preparation is.

> ⚠️ **But Apache Spark has mostly replaced MapReduce.** Because of YARN, Spark can run on your Hadoop cluster. It uses Hadoop's resource manager and file system, but it is **faster**.

---

# Part B — Apache Spark

## 3.2 What Spark is

> Spark is an **open source system that processes big data across many machines**. You can install it on your EMR cluster. **It is the modern replacement for MapReduce.**

**Why it is fast:**
- It **keeps data in memory** instead of writing to disk
- It **improves your queries** before running them
- 🔑 It uses a **Directed Acyclic Graph (DAG)**. This is its main trick. The DAG shows Spark **which steps depend on which other steps**, so it can **plan the work much better** than MapReduce.

**Languages you can use:** **Java, Scala, Python, R**

**You can reuse the same code for:** batch jobs, interactive queries, real time analytics, machine learning and graph processing.

> ⚠️ **What Spark is NOT for: OLTP** (normal transactional databases) **or simple batch jobs.** Spark is for **changing data as it arrives**. Expect this as a wrong answer option on the exam.

## 3.3 How Spark works inside

```
   ┌──────────────────────────┐
   │   DRIVER PROGRAM         │   ← the code you write
   │   (the SparkContext)     │
   └────────────┬─────────────┘
                │ ① it connects to
                ▼
   ┌──────────────────────────┐
   │   CLUSTER MANAGER        │   ← YARN, or Spark's own one
   │   it hands out resources │
   └────────────┬─────────────┘
                │ ② it gets executors
                ▼
   ┌──────────────────────────┐
   │   EXECUTORS on machines  │   ← they do the work and hold data
   │   ③ they get your code   │
   │   ④ they get the tasks   │
   └──────────────────────────┘
```

1. The **driver program** is your code. It controls everything through the **SparkContext**
2. The SparkContext connects to a **cluster manager**. This is **YARN**, or **Spark's own manager** if you are not using Hadoop
3. Spark **gets executors** on the machines. Executors are processes that **do the work and hold data**
4. Your **code is sent** to the executors
5. The SparkContext **sends tasks** to the executors to run

## 3.4 The parts of Spark

```
┌──────────┬──────────────┬─────────┬──────────┐
│ Spark SQL│Spark Streaming│ MLlib  │ GraphX   │
├──────────┴──────────────┴─────────┴──────────┤
│              SPARK CORE                      │
└──────────────────────────────────────────────┘
```

### Spark Core — the base
It handles **memory, recovery after failures, scheduling, sending out jobs, watching jobs, and talking to storage**. It has APIs in Java, Scala, Python and R.

Its basic data structure is the **RDD, or Resilient Distributed Dataset**. An RDD is a set of data **split up across the machines**.

### Spark SQL — ⭐ the one to know
> It is a **query engine that works across many machines**. It runs interactive queries **up to 100 times faster than MapReduce**.

| Feature | Detail |
|---|---|
| **Optimiser** | A **cost based optimiser** |
| **Storage** | **Columnar storage** and **code generation** make queries fast |
| **Data sources** | **JDBC, ODBC, JSON, HDFS, Hive, ORC, Parquet** |
| **Hive** | It can query Hive tables using **HiveQL** |

🔑 **The important part:** Spark SQL gives you a **DataFrame** in Python, or a **Dataset** in Scala. These have **mostly replaced RDDs** in modern Spark.

> **Why this matters to you:** modern Spark code looks like a **pandas DataFrame** or a **database table**. You write SQL commands. Spark works out how to run them **across the whole cluster**.

### Spark Streaming
> This does real time analytics, using the fast scheduling in Spark Core.

**How it works:** the data comes in as **small batches**, called mini-batches. The same application then analyses them.

🔑 **The big benefit: code you wrote for batch jobs also works on these mini-batches.** The *same code* works for both batch and real time.

**It can read from:** **Twitter, Kafka, Flume, HDFS, ZeroMQ** and **AWS Kinesis**.

**Structured Streaming — an easy way to picture it:**

```
   A normal Spark Dataset  = a database table
   A STREAMING Dataset     = a table that KEEPS GROWING
                             as new data arrives

   → you query it using TIME WINDOWS
     for example "the last one hour of the stream"
```

> **Structured Streaming treats incoming stream data as a database table that never ends. You can query it whenever you want.**

**How Kinesis fits in:** a producer sends data to a **Kinesis Data Stream**. The **KCL (Kinesis Client Library)** lets you build a **Spark Dataset on top of that stream**. Then you query it like any other Spark Dataset.

### GraphX
> It processes graphs across many machines.

⚠️ **This is not about charts and graphs.** Charts are QuickSight. This is the **computer science meaning of graph**: a structure made of **points and the lines between them**. For example, **people in a social network**.

It gives you **ETL, data exploration, and repeated graph calculations** so you can build and change graphs at a large scale.

---

## 3.5 ⭐ MLlib — the machine learning library

**This is the most exam relevant part of Spark for us.**

> **What makes MLlib special: every algorithm in it is built to run across many machines.**

🔑 **The main idea:** many machine learning algorithms **do not naturally split across machines**. Someone had to **redesign them** so the work could spread across a cluster. MLlib has done that.

> **Compare the two:** scikit-learn runs your algorithm on **one machine**. MLlib can **train on huge datasets across a whole cluster.**

### What MLlib gives you

| Type | Algorithms |
|---|---|
| **Classification** | **Logistic regression**, **Naive Bayes** |
| **Regression** | Works across a cluster |
| **Trees** | **Decision trees** |
| **Recommendations** | **Alternating Least Squares (ALS)** |
| **Clustering** | **K-Means** |
| **Finding topics in text** | **LDA.** It pulls topics out of documents. No labels needed |
| **Reducing dimensions and statistics** | **SVD**, **PCA**, and statistics functions, all across a cluster |
| **Workflow tools** | **Pipelines**, **feature transformation**, **saving models** |

> 📌 **You can use Spark inside SageMaker.** The course covers this later.

---

## 3.6 Zeppelin — the notebook

> **Zeppelin is a notebook for Spark.** You run Spark code **inside a web browser** and see the results straight away.

| What it does | Detail |
|---|---|
| Runs Spark code step by step | In a notebook |
| **Runs SQL queries** | On your Spark data, using **Spark SQL** |
| **Draws charts** | Using **matplotlib** and **seaborn** |

> **Why it matters:** it makes Spark feel like a normal data science tool. Data scientists can prepare data in a format they already know.

*(Related: **EMR Notebooks** from Part 1 do the same thing in a Jupyter style, with AWS services connected.)*

---
---
# 4. Feature Engineering & the Curse of Dimensionality

## 4.1 What is a feature?

A **feature** is one **column** in your training data. The model learns from these columns.

**Example. You want to guess how much money a person earns:**

| Feature | Is it useful? |
|---|---|
| Age | ✅ Yes. People usually earn more as they get older |
| Years of education | ✅ Yes |
| Job title | ✅ Yes |
| Height | ❌ No. It has nothing to do with money |
| The car they drive | 🤔 Maybe. But the car is a *result* of the money, not a cause |
| Favourite colour | ❌ No. It is just noise |

> The thing you are trying to guess is called the **label**. Everything else you feed in is a **feature**.

## 4.2 What is feature engineering?

> **Feature engineering means using what you know about the data to decide which features to keep, how to change them, and what new features to build.**

It is really four jobs in one:

```
   ┌──────────────────────────────────────────────────┐
   │  1. SELECT    → keep only the features that help │
   │  2. TRANSFORM → scale or encode them             │
   │  3. REPAIR    → deal with missing values         │
   │  4. CREATE    → build new features from old ones │
   └──────────────────────────────────────────────────┘
```

**An example of each one:**

| Job | Example |
|---|---|
| **Select** | Remove `favourite_colour`. It has no link to salary |
| **Transform** | Salary goes from 0 to 500,000. Age goes from 0 to 100. Scale both to 0 to 1. Now the model will not treat salary as more important just because its numbers are bigger |
| **Transform (encode)** | `city = "Pune"` is text. The model needs numbers, so turn it into numbers with one-hot encoding |
| **Repair** | 30% of rows have no income value. Do you delete them? Fill them with the average? Predict them? **Your choice changes how good the model is.** |
| **Create (maths)** | Income is very uneven. Most people earn 5 lakh, a few earn 5 crore. Take the **log** of it. Now the trend is a straight line, which the model can learn more easily |
| **Create (combine)** | You have `height` and `weight`. Combine them into **BMI**. Two features become one, and the new one means more |

### 🔑 The point the instructor repeats

> **You cannot throw all your data into an algorithm and hope for a good result.**

Feature engineering is **the art** of machine learning. It comes from **knowing your subject and from experience**. It is not a list of steps you follow. This is **why the exam tests it so much**. AWS wants to find the people who have really done this work.

## 4.3 ⭐ The Curse of Dimensionality

**This is the most important idea in the lecture.**

> **The more features you have, the bigger the space the model has to search. And a bigger space makes it harder to find a good answer.**

### Add one dimension at a time

```
  1 feature (age)              →  a LINE
     0 ──────────────── 100       one person is one point on that line

  2 features (age, height)     →  a SQUARE
     the person is a point somewhere on a flat surface

  3 features (age, height, income) → a CUBE
     the person is a point floating inside a box

  100 features                 →  a space with 100 directions
     this space is enormous, and your few thousand people
     are spread thinly inside it like dust
```

### Why this is bad. Two reasons

**① The data becomes sparse**

Imagine you have 1,000 people.

| Number of dimensions | What it is like |
|---|---|
| 1 (age only) | 1,000 people packed along one short line. **Everyone has neighbours, so patterns are easy to see** |
| 3 | Still fairly crowded |
| 100 | Every person is **alone in a huge empty space.** Nobody is near anybody else |

A model finds patterns by looking at **similar examples that sit close together**. If you spread them across too many dimensions, nothing is close to anything. The data becomes **sparse**, and the model cannot find the pattern.

**② Training becomes slow and expensive**

A neural network needs one input for **every feature**. More features means:

- A **very wide** input layer
- Probably a **very deep** network too, to find all the connections
- Much more computing power, and it becomes **much harder for the model to settle on an answer**

> 💡 **The short version:** more features does not mean more accuracy. After a point, more features make the model **worse**.

## 4.4 How to reduce the number of dimensions

### Method 1 — Experience and testing

This is what people really do:

```
   add or remove a feature  →  train again  →  did the score get better?
          ↑                                            │
          └────────── no → remove it ──────────────────┘
```

You use **knowledge of the subject and common sense**. It is not random guessing. It is testing with a reason behind it.

### Method 2 — PCA (Principal Component Analysis) ⭐

> **PCA takes many features and squeezes them into fewer features. It tries to keep as much information as possible.**

**The thing to remember:**

> ⚠️ The features PCA gives you are **made up by the maths**. You **cannot give them names**. They are combinations that hold the *meaning* of the original features.

**Example.** You give PCA `height`, `weight`, `shoe_size` and `arm_length`. It might give back **one** feature that really means "how big this person is". But PCA will not tell you that. It just calls it `PC1`.

| Property | PCA |
|---|---|
| Type | 🔑 **Unsupervised.** No labels needed, no training needed |
| What it does | Turns many dimensions into few |
| Output | **Made-up features you cannot name** |
| Cost | It needs **computing power** when you have many features |
| Covered | In detail later, in the modelling section |

### Method 3 — K-Means clustering

This is another way to reduce the data, and it is also **unsupervised**.

| | PCA | K-Means |
|---|---|---|
| Purpose | Squeeze many features into fewer | Put similar data points into **K groups** |
| Needs labels? | ❌ No | ❌ No |
| Output | Made-up features | A **group number** for each data point |

🔑 **Why "unsupervised" is important:** you do not need labelled data. You just give it your features, and it gives back a smaller set of dimensions.

## 4.5 How this appears in the exam

```
  If the question says...                   →  Think of
  ───────────────────────────────────────────────────────────────
  "too many features"                       →  PCA
  "reduce dimensions, no labels"            →  PCA or K-Means (both unsupervised)
  "model is bad, the data is sparse"        →  curse of dimensionality, remove features
  "the number ranges are very different"    →  scale or normalise
  "a text or category column"               →  encode it (one-hot)
  "some rows have missing values"           →  pick an imputation method
  "the numbers are very uneven"             →  log transform
```

---
---

# 5. TF-IDF and N-grams

**Why this matters here:** this is the theory behind the lab. The lab prepares text data with **Apache Spark on EMR** and builds a small search engine over Wikipedia.

## 5.1 What problem does TF-IDF solve?

> **Someone searches for a word. Which document is the best match?**

**TF-IDF means Term Frequency times Inverse Document Frequency.** It gives a score that says **how special a word is to one document**.

## 5.2 The two halves

### TF — Term Frequency
> **How many times a word appears *inside one document*.**

If a document says "machine learning" 40 times, that document is **probably about machine learning**. A high TF means the word is important **to this document**.

### DF — Document Frequency
> **How many documents contain that word**, across all your documents. For example all of Wikipedia.

A high DF means the word is **common and boring**. Words like **"the", "a" and "and"** appear in *every* document. So they tell you nothing about any single one.

### Put the two together

```
                      Term Frequency          (does this document use the word a lot?)
   score  =  ──────────────────────
                   Document Frequency         (but is the word common everywhere?)
```

🔑 **Why we call it "inverse":** dividing by DF is the same as **multiplying by 1/DF**. One divided by something is called its *inverse*. It is the same maths, just a different name.

**An example to make it clear:**

| Word in a document about ML | TF | DF | TF-IDF | Result |
|---|---|---|---|---|
| "the" | very high | **very high** (in every document) | **low** | useless |
| "machine" | high | medium | **high** | ⭐ useful |
| "learning" | high | medium | **high** | ⭐ useful |
| "aardvark" | 1 | very low | fairly low | rare, but not the main topic |

## 5.3 ⚠️ The log detail

> In real use we take the **log of the inverse document frequency**, not the plain value.

**Why:** in real text, a few words are extremely common and a very long list of words are rare. This kind of spread is called **exponential**. Taking the log **evens it out**, which gives better scores.

> 📌 Remember the pair: **word counts are exponential, so take the log.** This is the same reason as the log transform in Part 4.

## 5.4 Where TF-IDF is weak

| Weakness | What it means |
|---|---|
| 🔑 **Bag of words** | A document is treated as just a **pile of words**. The **order of the words is ignored.** "dog bites man" and "man bites dog" look the same |
| **Synonyms** | "car" and "automobile" are treated as two unrelated words |
| **Word forms** | "run", "ran" and "running" become three different terms |
| **Short forms and spelling mistakes** | "ML" and "machine learning". "recieve" and "receive" |
| **Capital letters** | Easy to fix. Just **make everything lowercase**, which is what the lab does |
| **Size** | Mapping every word against every document is **a lot of work**. 🔑 **This is why we use Spark** |

## 5.5 ⭐ N-grams — the fix for bag of words

Instead of using single words only, you also treat **groups of words that sit next to each other** as terms.

**Sentence: `I love certification exams`**

| Type | Terms you get |
|---|---|
| **Unigrams** (1 word) | `I` · `love` · `certification` · `exams` |
| **Bigrams** (2 words) | `I love` · `love certification` · `certification exams` |
| **Trigrams** (3 words) | `I love certification` · `love certification exams` |

> 🔑 An n-gram is every group of N words sitting next to each other. You slide a window along the sentence. A sentence with *W* words gives you **W − N + 1** n-grams.

**Why do this:** "machine learning" as one **bigram** means something very different from "machine" and "learning" as two separate words. N-grams bring back some of the word order that bag of words threw away.

## 5.6 ⭐ The TF-IDF matrix. AWS tests this exact example

The instructor says this clearly: **AWS sample questions go deep into this matrix.** You should know how to work out its size.

**We have 2 documents:**
- Document 1: `I love certification exams`
- Document 2: `I love puppies`

**Build the list of terms. Use unigrams and bigrams. Remove duplicates:**

```
  UNIGRAMS (unique across BOTH documents)
    I · love · certification · exams · puppies          → 5
       ↑ "I" and "love" are in both documents, but
         we count them ONCE. Duplicates are removed

  BIGRAMS (unique across BOTH documents)
    "I love"  ← in both documents, still counted once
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
   ROWS    = documents    → 2
   COLUMNS = unique terms → 9
   ───────────────────────────
   MATRIX SIZE = 2 × 9
```

> 🚨 **The trap:** people forget to **remove duplicate terms**, or they forget that **bigrams are terms too**. Either mistake gives the wrong size.

**The method to remember:**

```
  1. List every unigram in all documents → remove duplicates
  2. List every bigram in all documents  → remove duplicates
  3. Columns = total unique terms
  4. Rows    = number of documents
```

TF-IDF then **fills in every box** with a score for that term in that document.

## 5.7 Building a search engine with it

The simplest search you can build:

```
   BEFORE ANYONE SEARCHES (the slow part)
   ① Work out the TF-IDF score for every term in every document
      └─ this is the PREPARATION work, and it is why we need Spark on EMR

   WHEN SOMEONE SEARCHES (the fast part)
   ② The user types a word
   ③ Sort the documents by their TF-IDF score for that word
   ④ Show the top results
```

> 🔑 **The point of the lab:** the heavy work is **preparing the data at a large scale**. That is what this whole section is about. Spark and MLlib on EMR spread that work across a cluster. One machine cannot process all of Wikipedia.

---
---
# 6. Lab — TF-IDF on EMR Studio with PySpark

**The goal:** build a small Wikipedia search engine using TF-IDF. It runs on Spark through EMR Studio.

> 📌 **The instructor says it clearly: the exam does not ask you to write code.** So these notes cover the **setup, the steps and the cleanup**, not the PySpark code itself.

## 6.1 ⭐ The EMR Studio layers

This is the part worth remembering. There are three layers, one inside the other.

```
   ┌─────────────────────────────────────────────────┐
   │  EMR STUDIO                                     │  ← the shared workspace for a team
   │   (several people can work together)            │
   │                                                 │
   │   ┌─────────────────────────────────────────┐   │
   │   │  WORKSPACE                              │   │  ← the new name for "the notebook"
   │   │   (where Jupyter runs)                  │   │
   │   │                                         │   │
   │   │   ┌─────────────────────────────────┐   │   │
   │   │   │  EMR SERVERLESS APPLICATION     │   │   │  ← this RUNS the Spark code
   │   │   │   (or your own EC2 cluster)     │   │   │
   │   │   └─────────────────────────────────┘   │   │
   │   └─────────────────────────────────────────┘   │
   └─────────────────────────────────────────────────┘
```

| Layer | What it is |
|---|---|
| **EMR Studio** | The top layer. It is a **shared workspace** made for **teams**. In real work you name it after your team, not after one task |
| **Workspace** | 🔑 **This is the new name for the EMR Notebook.** It is where the Jupyter notebook lives |
| **EMR Serverless application** | The **computing power** that actually runs the Spark job. This is from Part 2 |

> 💡 **Why this is useful:** before, you had to open an **SSH tunnel** to reach a notebook running on a cluster machine. Now Studio does it for you. And the computing can be **serverless**, so there is no cluster to build.

## 6.2 🚨 Do not use the root account

> **Use an IAM user. Do not use the root user.**

**Why:** EMR Studio needs to **add IAM permissions to your user** so the serverless application can run. **It cannot do this for the root user.**

**What happens if you ignore this:** you get permission errors, or the notebook looks like it is running but nothing happens.

> 📌 This is also normal AWS good practice. It matches your own account rule: never do hands-on work as root.

## 6.3 The setup choices in the lab

| Setting | Choice | Why |
|---|---|---|
| Studio type | **Interactive workload** (the default) | We want a notebook we can type into |
| Computing | **EMR Serverless application** | No cluster to set up |
| S3 bucket | **Let AWS create one** | Saves IAM work |
| Service role | **Let AWS create one** | Same reason |
| Kernel | **PySpark** | Needed for Spark. Plain Python will not work |

**There is also a "Custom" option.** It gives you more control: exact IAM permissions, exact S3 buckets, or **your own EC2 based EMR cluster** instead of serverless. **You do not need it for the exam.**

### The S3 shortcut used in the lab
The lab did not use the custom setup. So the notebook can only reach the **bucket that Studio created by itself**. You find it under **Workspace Storage**. That is where the data file is uploaded.

> **To use a different bucket you need two things:** a network path from the VPC to S3, **and** IAM permissions on that bucket. 🔑 This pair, **network path plus IAM permission**, comes up again and again in the exam.

## 6.4 ⭐ The data preparation steps

This is the real content of the lecture.

```
   ① LOAD        read the TSV file from S3 into a Spark DataFrame
                 problem: there are no column names
                        │
   ② NAME        load it again with names: id, title, time, document
      COLUMNS            │
   ③ EXPLORE     count the empty documents  →  found 1  (a broken row)
                        │
   ④ CLEAN       keep only rows that are not empty → count again → 0 ✅
                        │
   ⑤ TOKENIZE    split each article into separate words
                        │
   ⑥ HASHING TF  give every unique word a NUMBER
                 and count how often it appears  =  TERM FREQUENCY
                        │
   ⑦ IDF         apply inverse document frequency
                 → the final "features" column holds the TF-IDF scores
                        │
   ⑧ SEARCH      turn the search word into its number, get its score
                 in each document, then sort
```

### Why we need to tokenize and hash

> 🔑 **The TF-IDF model needs numbers, not words.**

So every unique word must get its own number. Three tools do this:

| Spark MLlib tool | What it does |
|---|---|
| **Tokenizer** | Splits the article text into a **list of separate words** |
| **HashingTF** | Gives each unique word a **number**, and counts how often it appears. This gives you **TF** |
| **IDF** | Takes those TF values and produces the final **TF-IDF scores** |

> 📌 **HashingTF only does half the job.** It gives you **term frequency** only. You still need the **IDF** step to finish.

The result is kept as a **sparse vector**. Most documents use only a small number of all the words that exist. So almost every value is zero. Storing only the non-zero values is what makes this possible.

### The one empty document
There was **1 empty document**, and it was a **broken row**. The decision was to **delete it**.

> 💡 **The reason matters more than the action.** Missing data is a real decision (Part 4). Here it was **one bad row out of many**, so deleting it is safe. If 30% of the data had been missing, deleting would have been the wrong choice.

## 6.5 Why searching needs an extra step

You cannot just search for the word `"Gettysburg"`, because the model only knows numbers.

```
   "Gettysburg"
        │  run it through the SAME HashingTF model
        ▼
     116,775        ← the number that stands for that word
        │
        ▼
   get the TF-IDF score at that number for every document
        │
        ▼
   sort from highest score to lowest
```

> 🔑 **The key idea: you must convert the search word using the *same* model you used on the data.** If you use a different model, the numbers mean nothing.

**Results for "Gettysburg":**

| Rank | Article | Does it make sense? |
|---|---|---|
| 1 | Abraham Lincoln | ✅ Yes. He gave the Gettysburg Address |
| 2 | Abner Doubleday | ✅ Yes. A Civil War figure |
| 3 | American Civil War | ✅ Yes |
| 4 | Austin, Texas | 🤔 Not really |
| 5 | Assyria | ❌ No. This is noise |

> **The honest result:** the top answers are good, and the quality drops as you go down the list. That is normal for a bag of words method with no handling of synonyms or context. These are the Part 5 weaknesses showing up in real life.

## 6.6 🚨 Cleanup. Delete in this order

**Delete from the inside out.** You cannot delete a parent while the thing inside it still exists. And you cannot delete an application until you have **stopped** it.

```
   ① EMR Serverless application  →  STOP it, wait, then DELETE it
   ② Workspace                   →  delete
   ③ EMR Studio                  →  delete
   ④ (optional) leftover S3 files and the IAM role. They cost almost nothing
```

| Step | Where to find it |
|---|---|
| Serverless application | EMR → **Manage Applications** |
| Workspace | EMR Studio → **Workspaces** |
| Studio | EMR → **Studios** |

> ⚠️ **Why this matters to you:** idle EMR Serverless applications and Studio resources **keep charging you**. This is the same trap as Part 2. **Stopping is not the same as deleting.** The instructor warns that a forgotten SageMaker Studio can reach a **$1,000 monthly bill**.

## 6.7 Honest notes from the lab

- Starting the serverless application is **unreliable**. Sometimes it says "running" but gives no output. **Try again** until you get one that works.
- **One xlarge machine is only just enough** for this job, so it sometimes fails. Try again.
- **Restarting the kernel** has a useful side effect. It forces the serverless application to finish starting.

---
---

# 7. Imputing Missing Data

> **Imputation means filling in missing values.**

In real life **almost every dataset has gaps**. How you fill them changes how good your model is. This is an important feature engineering decision (Part 4).

## 7.1 ⭐ The ranking. Read this first

This whole lecture is really **one ordered list**. If you remember only one thing, remember this order:

```
   WORST  ┌────────────────────────────────────────────┐
          │  Delete the rows                           │  fast but careless
          │  Mean or median replacement                │  fast, but simple-minded
          │  Copy a similar column                     │  easy, sometimes sensible
          │  KNN           (for numbers)               │  uses other columns ✅
          │  Regression                                │  uses other columns ✅
          │  Deep learning (for categories)            │  best results, most work
          │  MICE                                      │  ⭐ the most advanced
          │  GET MORE REAL DATA                        │  🏆 truly the best
   BEST   └────────────────────────────────────────────┘
```

> 🚨 **The exam tip the instructor gives you:** if a question asks for the **best** way to fill missing data, the answer is **almost never "mean replacement"** and **almost never "delete the rows"**. Those two options look easy, and that is why they are there.

---

## 7.2 Mean replacement

> **Replace each missing value with the average of that *column*.**

```
   age column:  25, 32, ??, 41, 28        average of the others = 31.5
                        ↓
                25, 32, 31.5, 41, 28
```

### 🔑 Use the column, not the row
Take the average of **all the other values in the same column**. Averaging the *other columns in that row* would mean nothing. You cannot average someone's age with their income.

### ✅ Good points
| Good point | Why |
|---|---|
| **Fast and easy** | It is basically one line of code |
| **The overall average does not change** | You are adding the average, so the column average stays the same |
| **You do not lose any rows** | The number of rows stays the same |

### ⚠️ Use the **median** when there are outliers

> **Outliers pull the average far away from normal. The median is much less affected by them.**

**Example:** you have a table of people with an `income` column. Some people do not share their income, because they feel it is private. If a few **billionaires** are in the data, the **average income becomes very high**. Then every missing value gets filled with a silly number.

| | Affected by outliers? | Use it when |
|---|---|---|
| **Mean** | ✅ Yes, a lot | The data is fairly even |
| **Median** | ❌ Much less | 🔑 **The data has outliers** |

### ❌ Why it is still a weak method

**Problem 1. It ignores the links between columns.**

> It only looks at **one column at a time**. Any relationship between columns is lost.

**The example to remember:** **age** and **income** are clearly linked. Mean replacement does not know this. So it will say a **10 year old earns $50,000 a year**, because that is the column average.

**Problem 2. It does not work on category columns.**

You cannot take the average of `city` or `job_title`.

> 📌 **For categories, use the most common value instead.** This is called the **mode**. It is the same kind of idea, and it is just as simple-minded.

---

## 7.3 Deleting the rows

> **This is the fastest and easiest option. It is almost never the best one.**

### When it is acceptable
- You have **plenty of data**
- Only **a few rows** are affected. The one broken row in the Part 6 lab is a good example
- You are **testing quickly**, not building something real

### 🚨 The real danger: bias

> **Ask yourself: is there a pattern in which rows are missing?**

**The example to remember:** people with **very high or very low incomes** are **more likely to hide it**. So if you delete every row with a missing income, you **remove the rich people and the poor people** from your data. The model then only learns about middle incomes, and it will be very wrong at both ends.

```
   Original data:  poor ░░░  middle ████████  rich ░░░
   After deleting:           middle ████████
                   ↑ whole groups quietly disappeared ↑
```

> 🔑 **The test to use: is the missing data random, or is there a pattern?** If there is a pattern, deleting **makes your data biased**.

> 💡 **In practice:** fine for quick testing. **Do not leave it in a real system.**

---

## 7.4 Copy a similar column

A simple middle option.

**Example:** you have **movie reviews** with two columns. One is a **short summary** and one is the **full review text**. If the full text is empty, **copy the summary into it**.

> **Almost anything is better than deleting data**, and this costs you nothing.

---

## 7.5 ⭐ Use machine learning to fill the gaps

> **The idea is slightly strange: you build a model whose only job is to guess the missing values for your main model.**

### KNN — K Nearest Neighbours

> **Find the K most *similar* rows, and take the average of their values.**

```
   A row with a missing income
            │
            │ measure how far it is from every other row
            │ (for example using distance on scaled values)
            ▼
   Pick the K = 10 most similar rows
            ▼
   Take the average of THEIR income → use that value
```

| | |
|---|---|
| ✅ **The big benefit** | 🔑 It **uses the links between the other columns**. Mean replacement cannot do this. A 10 year old's nearest neighbours are other children, so you will not get the $50,000 mistake |
| ⚠️ **The limit** | It expects **numbers**. You cannot take the average of a category |
| 📌 **A detail** | You *can* use KNN on categories with something called **Hamming distance**. But KNN **works better on numbers** |

### Deep learning — for category columns

> 🔑 **Neural networks are very good at sorting things into categories.** So deep learning is a strong choice for filling in **category** columns.

| | |
|---|---|
| ✅ | **The results are very hard to beat** |
| ❌ | **It is complicated.** A lot of code, a lot of tuning, and a lot of computing power |

### Regression

Use **multiple regression** on the other columns to predict the missing one. It can find **straight line or curved** relationships. This is a sensible choice.

### MICE — ⭐ remember this name

> **MICE means Multiple Imputation by Chained Equations.**

> **It is the most advanced method for filling missing data.** It is an advanced version of the regression idea.

> 📌 **The instructor's tip, in his own words:** he did not see it on his exam, but *"if I were writing the exam, I might put that on there."* **If you see "MICE" as an option for filling missing data, it is very likely the right answer.**

---

## 7.6 🏆 The real best answer: get more data

> **Nothing beats collecting more real data of better quality.**

Filling in missing values only **hides the gap**. If you can go back to the source and collect complete data, do that instead.

> **Better data in means better results out.** You fill in missing values only when you truly cannot get more data.

## 7.7 Quick decision guide

```
  Situation                                   →  What to do
  ───────────────────────────────────────────────────────────────────
  Can you collect more real data?             →  🏆 do that
  Question asks for the BEST method           →  ⭐ MICE
  A missing NUMBER column                     →  KNN or regression
  A missing CATEGORY column                   →  deep learning
  The column has big outliers                 →  median, not mean
  A category, and you need something quick    →  the most common value (mode)
  Another column holds similar information    →  copy that column across
  One broken row, and lots of data            →  deleting it is fine
  There is a pattern in what is missing       →  🚨 do NOT delete. It will bias the data
```

---
---
# 8. Handling Unbalanced Data

> **Unbalanced data means you have far more of one answer than the other in your training data.**

## 8.1 🚨 First, get the words right

This confuses many people. The instructor says it confused him too.

> **"Positive" does NOT mean good. "Negative" does NOT mean bad.**

> 🔑 **Positive just means: *the thing you are looking for*.**

| What the model looks for | Positive case | Negative case |
|---|---|---|
| Find **fraud** | **Fraud** ✅ this is the positive case, even though fraud is a bad thing | A normal transaction |
| Find **a disease** | **Having the disease** | Being healthy |
| Find **a pod crash** | **The crash** | Running normally |

> 💡 Think of a medical test. A "positive COVID test" is not good news. It only means *the thing was found*.

## 8.2 The problem, with the usual example

**Fraud detection.** Real fraud is rare. Say it is **0.01%** of all transactions.

```
   Training data:
   ████████████████████████████████████████████  99.99%  NOT fraud
   ▏                                              0.01%  fraud
```

**What the model works out:**

> *"If I always say NOT FRAUD, I am right 99.99% of the time. My accuracy looks great."*

```
   Model accuracy:  99.99%   ← looks wonderful
   Fraud found:     0        ← completely useless
```

> 🚨 **This is the main point: high accuracy can hide a model that has learned nothing.** It is not really predicting. It just says "no" every time.

> 📌 **The instructor says this is mostly a problem with neural networks.**

---

## 8.3 Oversampling. Make copies of the rare class

> **Take the rare rows and copy them, chosen at random.**

```
   Before:  fraud ▏            not-fraud ████████████████
   After:   fraud ████████     not-fraud ████████████████
            ↑ the same few rows, copied again and again
```

> 💡 **The surprising part:** you would think exact copies could not help. But **with neural networks they do.**

**Result:** simple, cheap, and you lose no data. It is just a rough method.

---

## 8.4 Undersampling. Delete some of the common class

> **Instead of adding rare rows, you remove some common ones.**

```
   Before:  fraud ▏   not-fraud ████████████████
   After:   fraud ▏   not-fraud ████
                      ↑ real data has been deleted
```

> 🚨 **Deleting data is usually a bad choice. That data held useful information.**

### The one time it makes sense

> **When you have more data than your machines can handle.**

But even then:

> 🔑 **The better answer is to add more computing power and use a cluster.** Do not delete data. *(This is exactly what EMR and Spark in Parts 1 to 3 are for.)*

> 📌 **For the exam: if "undersampling" is one of the options, it is usually the weak answer.**

---

## 8.5 ⭐ SMOTE. The good answer

> **SMOTE means Synthetic Minority Over-sampling TEchnique.**

> **It creates *brand new* rare rows using K-Nearest Neighbours. It does not just copy the ones you have.**

### How it works

```
   For each row in the RARE class:
        │
        ① run KNN → find the rows most similar to it
        │
        ② take the AVERAGE of those neighbours
        │
        ▼
   ③ build a NEW row from that average
```

> 🔑 **Why it is better than plain oversampling:** the new rows are **made up, but based on real data**. Oversampling gives you the same row 50 times. SMOTE gives you 50 new rows that look believable.

> 📌 **The lecture says it does two things:** it creates new rare rows **and** removes some common rows.

| Method | What it does | How good |
|---|---|---|
| Oversampling | **Copies** rare rows | Basic |
| Undersampling | **Deletes** common rows | ⚠️ Usually bad |
| **SMOTE** | **Creates new** rare rows using KNN | ⭐ **The best of the three** |

> 🧠 **Notice the repeat:** KNN was used in Part 7 to fill missing values. Here it is used again for SMOTE. It is the same tool doing two different jobs: "find similar rows and average them".

---

## 8.6 Changing the threshold

This is a completely different idea. **Do not change the data. Change the point where you make the decision.**

> **A classification model does not say "fraud" or "not fraud". It gives you a *probability*.** *You* choose the cut-off point.

```
   the model says: "there is an 87% chance this is fraud"

   threshold = 0.90  →  not flagged
   threshold = 0.50  →  FLAGGED
```

### Which way should you move it?

```
   RAISE the threshold  ↑        LOWER the threshold  ↓
   ────────────────────────      ────────────────────────
   fewer things get flagged      more things get flagged
   ✅ fewer FALSE ALARMS         ✅ you miss fewer real cases
   ❌ you miss more real fraud   ❌ more false alarms
```

> 🔑 **This is always a trade-off. Moving the threshold cannot improve both sides at once.**

### ⭐ The real question: which mistake costs more?

**The fraud example, both ways:**

| Your choice | What happens |
|---|---|
| **Raise** the threshold | Fewer customers get their card blocked by mistake. But **some real fraud gets through** |
| **Lower** the threshold | You catch more fraud. But **more customers get blocked by mistake** |

> **For fraud, it is often better to flag too much than too little.** Missing real fraud usually costs more than a false alarm.

> 🚨 **The exam way of saying it: compare the cost of a false alarm with the cost of a missed case, then set the threshold.** This is a business decision, not a model decision.

---

## 8.7 ⚠️ Where the lecture is not exactly right

Two points. **Answer the exam the way the course teaches it.** These notes are for your real understanding.

**1. SMOTE does not delete rows from the common class.**

The lecture says SMOTE *"both generates new samples and under-samples the majority class."* Plain **SMOTE only adds new rare rows**. Doing both is a *different* method:

| Method | What it does |
|---|---|
| `SMOTE` | Adds rare rows only |
| `SMOTEENN` | SMOTE **plus** a cleanup step called Edited Nearest Neighbours |
| `SMOTETomek` | SMOTE **plus** a cleanup step called Tomek links |

**2. SMOTE does not take the plain average of the neighbours.**

The lecture says it takes "the mean of those neighbours". Here is what it really does:

```
  ① pick a rare row  A
  ② find its K nearest rare neighbours
  ③ pick ONE of them at random          → B
  ④ pick a random point ON THE LINE between A and B

        A ●────────✦────────● B
                   ↑
            the new row goes here
```

> **Why this matters:** if you averaged all K neighbours, every new row would sit near the middle of the group. Picking a random point on a line spreads the new rows **across the whole area**. That is what gives SMOTE its variety.

> 📌 Both of these are close enough that the lecture version still gets exam questions right. Just do not carry the wrong picture into real work.

---

## 8.8 Quick decision guide

```
  Situation                                      →  Answer
  ─────────────────────────────────────────────────────────────────
  "Best way to handle unbalanced data"           →  ⭐ SMOTE
  Rare case, high accuracy, useless model        →  unbalanced data problem
  Need more rare rows, cheaply                   →  oversampling (copies)
  Too much data for the machines                 →  undersampling, but adding compute is better
  Too many false alarms                          →  RAISE the threshold
  Missing too many real cases                    →  LOWER the threshold
```

---

## 8.9 What matters for an AI focused DevOps engineer

| | |
|---|---|
| 🛠️ **Job** | **Setting the threshold** is the part you will really touch. It is the same skill as setting an alert rule. Too sensitive and the team gets flooded with noise. Too strict and you miss the real problem |
| 🛠️ **Job** | **The threshold belongs in config, not inside the model.** You can change it without training again. So it should be deployable on its own, and it should be versioned with the model |
| 🛠️ **Job** | 🚨 **Resampling before splitting the data is a bug you can catch in a code review.** If SMOTE runs before `train_test_split`, the test scores are not real |
| 🧠 **Context** | Understand *why* a model with 99.99% accuracy can be useless. Then you will not accept "accuracy" as a release check, and you will understand a data scientist who says "the classes are imbalanced" |
| 📝 **Exam** | **The full name of SMOTE and how it works**, and the order of oversampling and undersampling. Learn the clue, do not go deeper |

---
---
# 9. Handling Outliers

This lecture answers three questions. **How do you find outliers? Should you remove them? And what does AWS use?**

First we need two bits of maths. Both are easy.

## 9.1 Variance (σ²)

> **Variance is the average of the squared differences from the mean.**

### Worked example. People waiting in a queue each hour

**The data: `1, 4, 5, 4, 8`**

**Step 1. Find the mean (the average)**
```
   (1 + 4 + 5 + 4 + 8) ÷ 5  =  22 ÷ 5  =  4.4
```

**Step 2. For each number, find how far it is from the mean**

| Value | Minus the mean | Difference |
|---|---|---|
| 1 | 1 − 4.4 | **−3.4** |
| 4 | 4 − 4.4 | −0.4 |
| 5 | 5 − 4.4 | 0.6 |
| 4 | 4 − 4.4 | −0.4 |
| 8 | 8 − 4.4 | **3.6** |

**Step 3. Square each difference**

| Difference | Squared |
|---|---|
| −3.4 | **11.56** ← far from the mean, so a big number |
| −0.4 | 0.16 |
| 0.6 | 0.36 |
| −0.4 | 0.16 |
| 3.6 | **12.96** ← far from the mean, so a big number |

### 🔑 Why do we square them? Two reasons
1. **The minus numbers would cancel out the plus numbers**, and the total would come to zero. Squaring makes every number positive.
2. **It makes outliers stand out.** A value far from the mean gets a much bigger score. Compare `11.56` with `0.16` above.

**Step 4. Take the average of the squared differences**
```
   (11.56 + 0.16 + 0.36 + 0.16 + 12.96) ÷ 5  =  25.2 ÷ 5  =  5.04

   VARIANCE = 5.04
```

## 9.2 Standard deviation (σ)

> **Standard deviation is the square root of the variance.**

```
   σ  =  √5.04  =  2.24
```

> 🔑 **This is why variance is written as σ², meaning sigma *squared*.** Sigma (σ) is the standard deviation. Square it and you get the variance. The symbol tells you the relationship.

**In real life people talk about standard deviation much more than variance.** This is because it uses the original units, like people or dollars, instead of squared units.

## 9.3 ⭐ Using σ to find outliers

> **A value inside **one standard deviation** of the mean is a normal value. Values outside that might be outliers.**

**Our data again. The mean is 4.4 and σ is 2.24:**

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

> 💡 **The real benefit: you no longer have to guess by looking.** Instead of "that number looks strange", you can say "that number is 2.1 standard deviations from the mean". Now you have **a number to back it up**.

### ⚠️ But you still choose the cut-off

> **How many standard deviations counts as an outlier? 1? 2? 3? That is your decision.**

There is **no fixed rule**. You look at the data, the chart and the spread, then decide. Saying a point is *"three standard deviations from the mean"* is the normal way to describe **how extreme** it is.

## 9.4 Box and whisker plots. The other method

> Box plots find outliers for you. They say an outlier is anything beyond **1.5 times the interquartile range (IQR)**.

```
         ┌───┬────────┐
    ○    │   │        │        ○  ○
         └───┴────────┘
    ↑      the box = the middle 50%     ↑
  outlier   (this is the IQR)        outliers

   the lines reach out to 1.5 × IQR. Anything past them is an outlier
```

> 📌 **Keep these two apart. With standard deviation, *you* pick the multiple. With box plots, the number is always *1.5 × IQR*.**

## 9.5 ⭐⭐ AWS Random Cut Forest

> **Random Cut Forest, or RCF, is the AWS algorithm for finding outliers and strange behaviour.**

**Where you find it:**

| Service | What it does there |
|---|---|
| **Amazon QuickSight** | Finds strange values in dashboards |
| **Kinesis Data Analytics** | 🔑 Finds strange values in **streaming** data |
| **Amazon SageMaker** | A built-in algorithm |
| And more | AWS keeps adding it to new services |

> 🚨 **The instructor's tip, in his own words: "Amazon seems really, really proud of their Random Cut Forest algorithm."** If a question is about **finding outliers or strange behaviour** and **Random Cut Forest** is one of the options, **it is very likely the right answer.**

---

## 9.6 ⭐ Should you remove outliers?

**This part needs thinking, not maths.**

> **Remove outliers when they do not belong to the thing you are modelling. Do NOT remove them just because they are annoying.**

### ✅ When removing is right

| Example | Why |
|---|---|
| **Movie recommendations** | A few **heavy users** have rated *every* film ever made. They would have **far too much power** over what everyone else is recommended. You do not want a handful of people controlling the model |
| **Users with very few ratings** | The other extreme. They give too little information to be useful |
| **Web log data** | 🔑 An outlier may mean **your data has a problem**: **bots, attack traffic, or automated programs**. These are not people, and you are trying to model people |

### ❌ When removing is wrong

> **If someone asks for the mean income in the United States, you cannot delete the billionaires because you do not like them.**

Those billions really **do** push the average up. That is a true fact about the data.

```
   Deleting them = changing the numbers to suit yourself.
   If they wanted a number that billionaires cannot affect,
   they would have asked for the MEDIAN.
```

> 🔑 **The rule: do not change your numbers by deleting outliers. But do delete outliers that do not belong to what you are modelling.**

## 9.7 The income demo

The setup: a normal spread of incomes around **$27,000**, plus **one billionaire** added at the end.

```
   BEFORE removing the outlier
   │█
   │█                                              ·  ← the billionaire
   └───────────────────────────────────────────────────
     ↑ every normal person is squashed into one thin bar

   AFTER removing anything beyond 2σ
   │      ▁▃▅█████▅▃▁
   └───────────────────────────────────────────────────
          ↑ now you can read it, and the mean is near $27,000 again
```

**What his function does:** find the **median**, find the **standard deviation**, then throw away anything more than **two standard deviations** away.

> 📌 **Notice that he used the median as the centre, not the mean.** This was on purpose. As in Part 7, **the median is much less affected by the outlier you are hunting**. If he had used the mean, the billionaire would have spoiled the very test designed to catch him.

> **The question he leaves you with:** *should you really throw away that billionaire?* It depends completely on **what the business is trying to achieve**.

## 9.8 In Python

**The maths from 9.1 and 9.2, checked:**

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

> 📌 **One thing to watch:** `np.var()` divides by **n**, which is what the lecture does. But `pandas.Series.var()` divides by **n−1** by default. Same data, slightly different answer. Use `ddof=0` in pandas to match NumPy.

**The function he demos:**

```python
def reject_outliers(data, m=2):
    centre = np.median(data)        # median, not mean. This is on purpose
    sd     = np.std(data)
    return data[abs(data - centre) < m * sd]

incomes = np.random.normal(27000, 15000, 10000)
incomes = np.append(incomes, [1_000_000_000])    # one billionaire

print(incomes.mean())                      # about 127,000  ← ruined
print(reject_outliers(incomes).mean())     # about 27,000   ← sensible again
```

**The box plot method from 9.4:**

```python
q1, q3 = np.percentile(data, [25, 75])
iqr = q3 - q1
lower, upper = q1 - 1.5 * iqr, q3 + 1.5 * iqr    # the 1.5 × IQR rule
outliers = data[(data < lower) | (data > upper)]
```

---

## 9.9 ⚠️ Where the lecture is not exactly right

Three points. **Answer the exam the way he teaches it.** These notes are for real work.

**1. "Inside one standard deviation is normal" is a weak rule.**

In a normal spread of data:

| Range | Data inside | Data *outside* |
|---|---|---|
| **1σ** | about 68% | **about 32%** |
| **2σ** | about 95% | about 5% |
| **3σ** | about 99.7% | about 0.3% |

> 🚨 **If you flagged everything beyond 1σ, you would mark about one third of perfectly normal data as outliers.** In real work people use **2σ or 3σ**. The lecture does say you choose the number yourself. Just do not use 1σ as your default. His own demo code uses `m=2`.

**2. Using standard deviation to find outliers works against itself.**

Look at the demo again. It uses the **median** as the centre, which resists outliers. But it measures the spread with the **standard deviation**, and σ is made much bigger by the billionaire you are trying to find. So the outlier makes the net wider, and then it slips through that wider net.

> **The properly safe version** uses **MAD, the Median Absolute Deviation**. Here both the centre *and* the spread resist outliers:

```python
from scipy.stats import median_abs_deviation

def reject_outliers_mad(data, m=3):
    centre = np.median(data)
    mad = median_abs_deviation(data, scale="normal")   # a spread that resists outliers
    return data[abs(data - centre) < m * mad]
```

> 📌 This is not on the exam. But if you ever build outlier filtering for real, **use MAD instead of σ**.

**3. "Kinesis Analytics" has a new name.**

The service the lecture calls **Kinesis Data Analytics** is now called **Amazon Managed Service for Apache Flink**. AWS has also been closing down the older SQL version, which is where the `RANDOM_CUT_FOREST` SQL function lived.

> **For the exam:** the link between **Random Cut Forest**, **streaming**, and **Kinesis** is still what gets tested. Exam questions are usually behind the latest names. So learn both names.

---

## 9.10 Quick decision guide

```
  Situation                                        →  Answer
  ──────────────────────────────────────────────────────────────────
  AWS service for finding outliers                 →  ⭐⭐ Random Cut Forest
  Finding strange values in a STREAM               →  Kinesis Analytics + RCF
  Find outliers using maths                        →  standard deviations from the mean
  Box plot definition of an outlier                →  beyond 1.5 × IQR
  Bots or attack traffic in web logs               →  remove. They are not what you model
  Heavy users controlling recommendations          →  remove. They have too much power
  Billionaires affecting a requested MEAN          →  🚨 keep them. That is real data
  You want a number outliers cannot affect         →  use the MEDIAN instead
```

## 9.11 What matters for an AI focused DevOps engineer

| | |
|---|---|
| 🛠️ **Job** | **This is the most useful part of Section 3 for you.** Finding outliers is the same thing as observability. Alerts based on standard deviation are how dynamic alerting works. **Kinesis Analytics with Random Cut Forest** is a real way to find strange behaviour in streaming data. You could build this, not just study it |
| 🛠️ **Job** | **Mean against median matters in your own dashboards.** One very slow request can ruin an average latency number. This is exactly why we use **p50, p95 and p99 percentiles** instead of averages |
| 🧠 **Context** | The thinking part: *is this outlier bad data or real data?* A traffic spike might be a bot (remove it) or a real product launch (keep it). You already make this decision when you read a metrics graph |
| 📝 **Exam** | **Random Cut Forest and which services have it**, and **1.5 × IQR** for box plots. You will probably not have to do the maths by hand, but know that **σ² is variance and σ is standard deviation** |

---
---
# 10. Binning, Transforming, Encoding, Scaling, Shuffling

These are the last five feature engineering tools. **One-hot encoding and scaling are the two most likely to appear in the exam.**

---

## 10.1 Binning

> **Binning means turning numbers into categories by putting them into groups.**

```
   age 22.37  ─┐
   age 25     ─┼──→  group: "20s"
   age 29     ─┘

   age 31     ─┐
   age 38     ─┴──→  group: "30s"
```

Instead of training on "this person is 22 years and 3 months old", you train on "this person is **in their twenties**".

### Why would you do this?

**Reason 1. ⭐ Your measurements are not exact. This is the good reason**

> If your measurement is not precise, there is **no real information** in `22.37` compared with `22.38`.

People get their birthday wrong, or give a different answer on a different day. **Binning hides that lack of precision.**

**Reason 2. You want to use a model that only takes categories**

> ⚠️ **The instructor says this reason is weak.** Binning **throws information away**. If this is your reason, think carefully about it.

> 🔑 **The rule: the only good reason to bin is to remove uncertainty or errors in the measurement.**

### ⭐ Quantile binning

> **Quantile binning groups data by its position in the spread. Every group ends up with the same number of rows.**

```
   NORMAL binning (by range)          QUANTILE binning (by count)
   20s:  ████████████                 group 1:  ████
   30s:  ████                         group 2:  ████
   40s:  █                            group 3:  ████
   ↑ the groups are very uneven       ↑ EVERY group has the same count
```

> 📌 **The one fact to remember: quantile binning gives you groups of equal size.** That is the whole difference.

---

## 10.2 Transforming

> **Apply a maths function to a feature so it suits your algorithm better.**

### Why. Models find curved data hard

If a feature grows **exponentially**, taking the **logarithm** can turn the curve into a straight line. A straight line is much easier for a model to learn.

```
   The raw feature x (a curve)          After taking ln(x) (a straight line)
       │        ╱                              │      ╱
       │      ╱                                │    ╱
       │   ╱                                   │  ╱
       │╱                                      │╱
       └──────────────                         └──────────────
   hard for a model to follow            much easier to follow
```

> 🧠 **You have seen this idea twice already:** the log transform in Part 4, and the log of IDF in Part 5. When data grows exponentially, **take the log**.

### ⭐ The YouTube example

YouTube published a paper about how their recommendations work. In their feature engineering:

> **For any number feature `x`, such as "how long since you watched this video", they also feed in `x²` and `√x`.**

| What they feed in | What the model can then learn |
|---|---|
| `x` | straight line relationships |
| `x²` | trends that **grow faster** than a straight line |
| `√x` | trends that **grow slower** than a straight line |

> 🔑 **The important part: they do not *replace* the feature. They *add new features* next to it.** The original `x` is still there. And it made their results better.

> ⚠️ **But remember the curse of dimensionality from Part 4.** Adding `x²` and `√x` gives you three times as many features. Feature engineering is **the balance between enough information and too much**.

---

## 10.3 ⭐⭐ One-hot encoding

> **Make one slot for every category. Put a `1` in the slot that applies, and `0` in all the others.**

> 🚨 **The instructor says plainly: "that is probably something you'll see on the exam."**

### The handwriting example

You are recognising handwritten digits from **0 to 9**. The picture shows an **8**:

```
   category:   0    1    2    3    4    5    6    7    8    9
               ─    ─    ─    ─    ─    ─    ─    ─    ─    ─
   encoded:    0    0    0    0    0    0    0    0    1    0
                                                      ↑
                                      this 1 means "this is an 8"
```

**More examples:**

```
   the digit 0  →  1 0 0 0 0 0 0 0 0 0   ← first slot
   the digit 1  →  0 1 0 0 0 0 0 0 0 0   ← second slot
   the digit 8  →  0 0 0 0 0 0 0 0 1 0   ← ninth slot
```

> 📌 **Counting starts at 0.** So the digit `8` goes in the **ninth slot**. There is exactly one `1` and the rest are `0`. That is why it is called "one hot".

### 🔑 Why deep learning needs this

> **A neuron is either on or off.**

You **cannot** feed the number `8` into a neuron and expect it to mean "the category eight". The model would think 8 is *bigger than* 1. But categories have no order. 8 is not bigger than 1 when they are just names.

> **So one label becomes ten slots, and exactly one of them is on.**

---

## 10.4 ⭐ Scaling and normalising

> **Most models need their features to be in similar number ranges.** Many also prefer the data to be **spread around zero**, especially **neural networks**.

### 🚨 Why it matters. The size problem

**You want to predict something using `income` and `age`:**

```
   income:  50,000      ← very big numbers
   age:     30          ← very small numbers
```

Without scaling, **income controls the model just because its numbers are bigger**. Not because it matters more. The model ends up wrong.

**After you scale both to the same range, say 0 to 1**, each feature counts on its own merit.

### Which models care?

| Model type | Does it care about scale? |
|---|---|
| Neural networks and deep learning | ✅ **Very much** |
| Most other algorithms | ✅ Yes |
| 📌 **Decision trees** | ❌ **Not really.** This is a known exception |

### The tool

**scikit-learn has a preprocessing module.** **`MinMaxScaler`** does the scaling for you in one line.

### 🚨 The trap: scale the answer back

> **If your model predicts a *number*, and not a category, you must undo the scaling on the output.**

```
   income 50,000  ──scale──→  0.62  ──→  MODEL  ──→  0.71
                                                      │
                                           ⚠️ this is NOT a salary
                                                      │
                                           ──undo the scaling──→  57,000 ✅
```

> **If you forget this, your predictions are meaningless numbers between 0 and 1.**

---

## 10.5 Shuffling

> **Mix up the order of your training data.**

### Why

> **The order in which the data was collected can leave a hidden pattern in it.** The model will find that pattern and learn it by mistake.

**Example:** your data was collected one store at a time, and store A was recorded first. Then "early rows" secretly means "store A". The model may learn the collection order instead of anything useful.

> 💡 **The instructor's point:** there are many stories of a model giving terrible results, and **just shuffling the data** fixed it. It is cheap to do and easy to forget.

---

## 10.6 ⚠️ Where the lecture is not exactly right

Three points. **Answer the exam the way he teaches it.**

**1. One-hot labels go to the OUTPUT layer, not the input neurons.**

The lecture says the one-hot label "is going to be fed into ten different **input** neurons". For handwriting recognition that is the wrong way round:

```
   INPUT layer    ← the pixels of the image (784 for a 28×28 picture)
        ↓
   hidden layers
        ↓
   OUTPUT layer   ← 10 neurons, one for each digit. THIS is where
                    the one-hot label is compared
```

> **The label is the thing you are trying to predict**, so it belongs at the output. One-hot encoding *is* used on inputs as well. But that is for **category columns** like `city` or `payment_type`, not for the label.
>
> 📌 The *method* he describes is completely correct: one slot per category, exactly one `1`. Only the position in the network is wrong.

**2. MinMaxScaler does not give you data "spread around zero".**

The lecture puts both ideas together, but they are two different tools:

| Tool | What you get | Use it when |
|---|---|---|
| **`MinMaxScaler`** | Everything squeezed into **0 to 1** | You want a fixed range |
| **`StandardScaler`** | **Mean of 0, standard deviation of 1** | 🔑 This is the "around zero" one |

> 🚨 **And neither tool changes the *shape* of your data.** Scaling only moves and stretches the numbers. It cannot turn uneven data into evenly spread data. For that you need a **transform**, like log or Box-Cox. That is section 10.2, not 10.4. The lecture treats scaling and normalising as one idea. They are related, but they are not the same.

**3. One-hot encoding can cause the curse of dimensionality.**

Ten digits is fine. But if you one-hot encode a column with **50,000 different product IDs, you create 50,000 columns**. That is exactly the sparse, high dimension problem from Part 4.

> **What real systems use instead: embeddings.** An embedding is a learned list of maybe 50 numbers, instead of 50,000 mostly empty columns. The same YouTube paper he mentions uses embeddings a lot. You do not need this for the exam. But it explains why one-hot is not always the answer.

---

## 10.7 Quick decision guide

```
  Situation                                     →  Tool
  ────────────────────────────────────────────────────────────────────
  Turn numbers into categories, by range        →  binning
  Need the SAME number of rows in each group    →  ⭐ quantile binning
  Measurements are not precise                  →  binning (the good reason)
  A feature that grows very fast                →  log transform
  You think there are curved trends             →  add x² and √x as NEW features
  A category going into a neural network        →  ⭐⭐ one-hot encoding
  Features have very different number sizes     →  scale them (MinMaxScaler)
  Model predicts a number, output looks wrong   →  🚨 you forgot to undo the scaling
  Model behaves oddly for no clear reason       →  shuffle the training data
  You are using decision trees                  →  scaling matters much less
```

## 10.8 What matters for an AI focused DevOps engineer

| | |
|---|---|
| 🛠️ **Job** | **Scaling causes real production bugs.** The scaler used during training must be **saved and used again at inference time**. If training and serving scale differently, the predictions go wrong and nothing shows an error. This is called *train/serve skew*. It is really a versioning problem, which is your area |
| 🛠️ **Job** | 🚨 **Forgetting to undo the scaling is a real incident.** The model "works", but it returns values between 0 and 1, because the reverse step was left out of the serving code |
| 🛠️ **Job** | **Shuffling belongs in the pipeline.** Hidden order patterns come from *how the data was collected*, which comes from your ingestion design |
| 🧠 **Context** | Understand **why** one-hot encoding exists. Neurons are on or off, and `8` is not "bigger than" `1` when they are categories. Then the preparation steps in someone's pipeline are not a mystery to you |
| 📝 **Exam** | **One-hot encoding**, which he points at directly. **Quantile binning gives equal sized groups.** And **decision trees are the exception that does not care about scale** |

---
---
# 11. Tokenization & Text Preprocessing for AI

> **This lecture moves from classic machine learning to AI and LLM work.** The basic idea is the same as the encoding in Part 10. Models need numbers, not words. But the method is different.

## 11.1 What tokenization is

> **Tokenization means turning text into numbers that a model can work with.**

Inside, models only do maths. They cannot work with the word `"patient"`. So normal language has to become numbers first.

```
   "Patient shows signs of afib"
              │
              ▼  TOKENIZER
   ["Patient", " shows", " signs", " of", " a", "fib"]
              │
              ▼  each token gets an ID number
   [34958, 2342, 11021, 315, 264, 20716]
              │
              ▼  each ID becomes an EMBEDDING VECTOR
   [[0.21, -0.88, …], [0.04, 0.33, …], …]
       ↑ a list of numbers that holds the MEANING of that token
```

## 11.2 ⭐ Tokens are NOT words

**This is the main point of the lecture.**

> **A token can be a whole word, part of a word (a subword), a phrase, or a unit that only that model uses.**

What matters is **the meaning held by that word or part of a word**.

### The `afib` example

In the lecture's sentence, most words became one token each. But **`afib` was split into `a` and `fib`**.

```
   what it means:  afib  = atrial fibrillation, one medical condition
   what we got:    "a" + "fib"   ← two tokens, with unrelated meanings
```

> **Why this is a problem:** `a` and `fib` have their own meanings. Splitting a medical term this way can weaken the idea the model should learn. Ideally **`afib` would be one token on its own**.

> 🧠 **This is why tokenizers for a specific subject exist.** A general tokenizer was trained on web text. It has not seen enough medical words to give them their own tokens.

## 11.3 ⭐ Why your choice of tokenizer matters

| Result | Detail |
|---|---|
| **The model behaves differently** | Different tokenizers split text in different ways, so the model sees something different |
| 💰 **The token count changes** | 🔑 **You usually pay per token.** A tokenizer that splits text more costs you more money for the same text |

> 🔑 **The sentence worth remembering for the exam: your choice of tokenizer affects both how the model behaves and how much it costs.**

**A rough guide for English:** **1 token is about 0.75 words, or about 4 letters**. Code, other languages and rare technical words use up many more tokens.

---

## 11.4 Cleaning up the text

The normal text cleaning steps, plus one that is special to AI:

| Step | What and why |
|---|---|
| **Make it lowercase** | So `Patient` and `patient` are not treated as two different words |
| **Remove unwanted characters** | Leftover markup, control characters, broken characters |
| ⭐ **Remove text that is not relevant** | **This is the AI specific one.** See below |

### 🔑 Why removing irrelevant text matters so much for AI

> **Do not fill the context with things that have nothing to do with the task.** Irrelevant text **confuses the model and leads it off track.**

This is different from classic machine learning, where extra text is mostly just noise. With an LLM, irrelevant text **makes the answer worse**. And you **pay for every token of it**.

## 11.5 Work for your own subject area

| What to do | Why |
|---|---|
| **Add training examples for your subject** | Your own technology, your own way of saying things, your own situations |
| **Make sure rare cases appear enough** | 🧠 **This is the same idea as unbalanced data in Part 8.** Rare cases need enough examples before a model can learn them |

> ⭐ **The goal in one line: make the training data a fair and useful sample, WITHOUT changing what it means.**

That is the balance. Clean it, cut it down to what you need, tokenize it properly, **but do not change the meaning**.

## 11.6 How you do this on AWS

| Option | Notes |
|---|---|
| **The model does it for you** | Most AI models tokenize inside, so you often do not touch it |
| **SageMaker Data Wrangler** | 🔑 **It has its own tokenization feature**, plus all the other transforms from Parts 7 to 10 |

> 📌 **What the instructor says about the exam: "the exam is only going to care about the concepts, not the actual console steps."** The SageMaker screens change often, so learning the click steps is a waste of time.

---

## 11.7 ⚠️ Where the lecture is not exactly right

**1. Do not make text lowercase for modern LLMs.**

Making text lowercase is normal advice for **classic NLP**, like TF-IDF and bag of words in Part 5. For modern models it is usually **wrong**:

- Capital letters carry real meaning. **`US` and `us`** are different. **`Apple` and `apple`** are different. Short forms and names need capitals
- Modern tokenizers **know about capital letters** and were **trained on normal mixed text**. If you send only lowercase, it does not match what they were trained on

```
   bert-base-UNCASED   → it lowercases for you (an older style)
   bert-base-CASED, GPT, Llama, Claude → they care about capitals, so leave the text alone
```

> 📌 **For the exam, "make it lowercase" is the expected answer.** In real AI work, do not do it unless your model is an uncased one.

**2. The `afib` split is not really an error you go back and fix.**

The lecture calls it a mistake to correct. In truth it is **how subword tokenization is designed to work**. That design is what lets a fixed list of tokens handle words it has never seen before.

**And you usually cannot fix one split by hand.** Your real options are:

| Option | What really happens |
|---|---|
| Add `afib` to the token list | You must **make the embedding layer bigger and train more.** The new token starts out meaning nothing |
| Use a **model built for your subject** | For example a medical model whose tokenizer already knows these words. **This is usually the right answer** |
| Do nothing | Often fine. With enough examples, the model can learn `af` + `##ib` from the words around it |

> 🔑 **His main point is still correct: tokenization quality matters, and special subject words are where general tokenizers do badly.** Just do not expect to fix single splits by hand.

---

## 11.8 Quick decision guide

```
  Situation                                      →  Answer
  ───────────────────────────────────────────────────────────────────
  Turning text into something a model can read   →  tokenization
  A token is…                                    →  a word, a SUBWORD, or a phrase
  Tokens become…                                 →  embedding vectors (meaning)
  The bill went up but the content did not       →  the tokenizer, or the token count
  Subject words are being split badly            →  use a tokenizer or model for that subject
  Irrelevant text in the prompt                  →  remove it. It confuses AI AND costs money
  Rare cases handled badly                       →  add more examples of them
  AWS tool for tokenization and transforms       →  ⭐ SageMaker Data Wrangler
```

## 11.9 What matters for an AI focused DevOps engineer

> **This is the most useful lecture in Section 3 for your career.** Tokens are the unit of cost, the unit of speed and the unit of capacity in every LLM system you will run.

| | |
|---|---|
| 🛠️ **Job** | 💰 **Tokens are what you get billed for.** Cost planning, team budgets, rate limits and quota alerts are all counted in tokens. "Why did our Bedrock bill double?" is a question that comes to you. The answer is often a bigger prompt or a changed tokenizer |
| 🛠️ **Job** | **Tokens are also your capacity limit.** Context windows are measured in tokens. So checking requests, cutting them short, and choosing chunk sizes for RAG are all token budgeting. It is a sizing job, like setting memory limits on a pod |
| 🛠️ **Job** | **Count the tokens before you send the request, not after.** A request that is too big fails at the provider. Checking it locally with the right tokenizer turns a paid failure into a free one |
| 🛠️ **Job** | **The tokenizer is a versioned artefact**, like the scaler in Part 10. Change the model and the tokenizer changes too. Token counts, costs and cut-off behaviour all change with it. Put that in your release notes |
| 🧠 **Context** | Knowing that tokens are not words explains why other languages and code cost more. It also explains why "keep it to 500 words" is not the same as "keep it to 500 tokens" |
| 📝 **Exam** | **Tokens can be words, subwords or phrases.** **Tokens become embeddings.** **The tokenizer affects behaviour and cost.** **SageMaker Data Wrangler does tokenization.** Concepts only, no console steps |

---
---
# 12. Data Masking and Anonymization

> ⚠️ **This lecture is from the security section of the course.** The instructor says the course has covered it before, and he is going over it again because the exam expects you to know it.

## 12.1 What problem are we solving?

You have **sensitive data**. The most common type is **PII, which means Personally Identifiable Information**. It is data that can identify a real person.

Examples: credit card numbers, national ID numbers, passwords, phone numbers, email addresses.

> **The goal: let people use the data, without letting them see the sensitive part.**

There are two main ways to do this. **Masking** and **anonymization**.

---

## 12.2 Masking. Hide part of the value

> **Masking means covering up part of the data so you cannot read it.**

You have seen this many times already:

```
   Credit card on your bill:   **** **** **** 4829
                               ↑ hidden        ↑ last 4 digits kept

   National ID number:         *** ** 1234

   A password as you type it:  ••••••••
```

**Why keep the last four digits?** So you can still tell which card it is, but a person who steals the bill **cannot use the number**.

### Where AWS does this for you

| Service | What it offers |
|---|---|
| **AWS Glue DataBrew** | Built-in masking |
| **Amazon Redshift** | Built-in masking, using a masking policy |

### The Redshift example he shows

```sql
CREATE MASKING POLICY mask_credit_card_full
WITH (credit_card VARCHAR(256))
USING ('000000XXXX0000'::TEXT);
```

Reading it line by line:

| Part | Meaning |
|---|---|
| `CREATE MASKING POLICY` | Make a new masking rule in Redshift |
| `mask_credit_card_full` | The name you give the rule |
| `WITH (credit_card VARCHAR(256))` | The column this rule applies to, and its type |
| `USING (...)` | What to show instead of the real value |

> 📌 **The instructor says directly: you will not need to remember this SQL for the exam.** Just know that **Redshift and Glue DataBrew can mask data for you**.

---

## 12.3 Anonymization. Replace the value completely

> **Anonymization means replacing the data with something that cannot be traced back to the person it came from.**

Masking hides part of a value. Anonymization replaces the whole thing. Here are four ways to do it.

### ① Random replacement

Put random data in place of the real value. The credit card number becomes a made-up number.

### ② Shuffling

Mix up the values **inside one column**, so they no longer match the right person.

```
   BEFORE                          AFTER SHUFFLING
   Name      Card                  Name      Card
   ──────────────────              ──────────────────
   Sachin    1111                  Sachin    3333
   Priya     2222                  Priya     1111
   Rahul     3333                  Rahul     2222

   The real card numbers are all still there.
   But nobody is connected to their own card any more.
```

### ③ Encryption

Lock the value using a key. There are two kinds:

| Type | What happens | What it means |
|---|---|---|
| **Deterministic** | The same input **always** gives the **same** output | You can still match rows and join tables |
| **Probabilistic** | The same input gives a **different** output each time | Safer, but you cannot match rows any more |

### ④ Hashing

Run the value through a **hash function**. A hash function turns any text into a fixed scrambled value.

> 📌 **One point the instructor makes:** two different inputs can sometimes produce the **same hash**. This is called a collision. He says this actually **makes the data more anonymous**, because you can no longer be sure which input produced it.

---

## 12.4 🏆 The best answer: do not keep it at all

> **If you do not need the credit card numbers or the passwords, do not take them.**

```
   Option 1:  Delete the sensitive column during your ETL job
   Option 2:  Never import it in the first place   ← even better
```

> 🔑 **His closing line, and the one to remember: the safest way to handle personal data is to not have it in the first place.**

If the data is not in your system, it cannot leak, it cannot be stolen, and you do not have to protect it.

---

## 12.5 ⚠️ Where the lecture is not exactly right

**1. Hashing alone is weak for credit cards and ID numbers.**

The lecture suggests hashing makes data anonymous. For most PII it does not, and this matters in real work.

**The reason:** a hash always gives the same output for the same input. So an attacker can simply **try every possible value** and compare the hashes.

```
   A 16 digit card number has a limited set of possible values.
   A computer can hash all of them and build a lookup table.
   Then your "anonymous" hash is matched back to the real number.
```

| Method | Is it safe for PII? |
|---|---|
| Plain hash | ❌ No. An attacker can guess every value |
| **Salted hash** | ✅ Better. A random value is added before hashing |
| **Tokenization** | ✅ Best. The real value is stored in a separate secure vault, and your data holds only a random token |

> 📌 **For the exam, "hashing" is still a listed anonymization method.** In real work, do not use a plain hash on card numbers or ID numbers.

**2. Deterministic encryption leaks information.**

The lecture presents deterministic and probabilistic as a simple choice. There is a cost to deterministic encryption:

> **If the same input always gives the same output, then anyone can see which rows share a value**, even without the key. If one value appears far more often than the others, it is often possible to guess what it is.

Use deterministic encryption only when you really need to join or match the rows.

**3. Creating a Redshift masking policy is not enough on its own.**

`CREATE MASKING POLICY` only defines the rule. You must then **attach it** to a table and to the users or roles it applies to. Until you attach it, nothing is masked.

> 📌 Not exam material, since he says the syntax is not tested. But it matters if you ever set this up.

---

## 12.6 Quick decision guide

```
  Situation                                      →  Answer
  ───────────────────────────────────────────────────────────────────
  Show part of a value, hide the rest            →  masking
  AWS services with built-in masking             →  ⭐ Glue DataBrew and Redshift
  Replace the value so it cannot be traced       →  anonymization
  Break the link between person and value        →  shuffling the column
  Same input must give the same output           →  deterministic encryption
  Safest encryption, no matching needed          →  probabilistic encryption
  You do not need the sensitive data at all      →  🏆 delete it, or never import it
```

## 12.7 What matters for an AI focused DevOps engineer

> **This is the most directly useful lecture in these notes for your day job.** Handling personal data is a platform job, not a data science job.

| | |
|---|---|
| 🛠️ **Job** | 🏆 **"Do not collect it" is a design rule you can enforce.** This is called **data minimisation**. It is the strongest control you have, and it is decided in the pipeline, which is your area |
| 🛠️ **Job** | 🚨 **PII in logs is the most common leak.** A card number masked in the database but printed in an application log is still a leak. Log scrubbing belongs in your logging setup |
| 🛠️ **Job** | **Masking belongs at the source, not in the application.** If every service has to remember to mask, one of them will forget. Redshift and DataBrew masking apply the rule in one place |
| 🛠️ **Job** | **Non-production environments are the usual problem.** Copying production data into a test cluster copies the PII too. Anonymise or shuffle it during the copy |
| 🧠 **Context** | Know the difference: **masking hides part of a value. Anonymization removes the link to the person.** Also know that **deterministic encryption lets you join rows, probabilistic does not.** That trade-off decides what the data team can still do with the data |
| 📝 **Exam** | **Glue DataBrew and Redshift both support masking.** The four anonymization methods: **random replacement, shuffling, encryption (deterministic or probabilistic), and hashing.** And the best answer is usually **do not store it at all** |

---
---

# 13. Validating Training Data for AI Models

> This lecture is about **checking your training data before you use it**. The instructor says clearly that the exam only wants the **high level ideas**, not deep detail.

---

## 13.1 What makes training data "good"

The lecture gives one sentence to remember. Good training data is:

```
   ①  STRUCTURALLY VALID      →  it is in the right FORMAT
   ②  SEMANTICALLY TRUSTWORTHY →  the MEANING is correct and useful
```

These are two separate checks. Data can pass one and fail the other.

| | What it means | Simple example of failing |
|---|---|---|
| **Structurally valid** | The file format is what the training tool expects | A missing field, a broken line of JSON |
| **Semantically trustworthy** | The content is true, useful, and does not confuse the model | A line that says the return window is 30 days, when it is really 15 days |

> 🔑 **The important point: a file can be perfectly formatted and still be full of wrong information.** A format check will not catch that.

---

## 13.2 The format part: JSONL with prompt and completion

Every training tool expects a specific format. The one the lecture names is:

> **JSONL, with a `prompt` field and a `completion` field.** This is the common format for **fine-tuning**.

**What is JSONL?** It means **JSON Lines**. One JSON object on each line. No commas between lines, no brackets around the whole file.

```jsonl
{"prompt": "What is your return window?", "completion": "You can return any item within 30 days of delivery."}
{"prompt": "How do I track my order?", "completion": "Open My Orders and select Track Shipment."}
{"prompt": "Do you ship outside India?", "completion": "Yes, we ship to 40 countries. Delivery takes 7 to 14 days."}
```

**What you are actually doing:** you give the model many examples of a question, paired with the **answer you wish it would give**. The model learns the pattern.

> 📌 Each pair is a **prompt** and a **high quality completion**. The word "completion" just means the answer.

---

## 13.3 The meaning part: what bad data looks like

The lecture lists the problems to look for.

| Problem | What it is |
|---|---|
| **Malformed data** | Broken lines the tool cannot read |
| **Missing fields** | A prompt with no completion |
| **Duplicates** | The same example repeated many times |
| ⭐ **Contradictory information** | Two examples that disagree with each other |
| **Mislabeled information** | The answer is attached to the wrong question |
| **Poor quality information** | The answer is weak, vague, or unhelpful |

### The phrase to remember

> 🔑 **"Garbage in, garbage out."** If you train a model on bad data, you get a bad model.

### Why contradictions are the worst one

The instructor gives a clear example. Imagine two training examples about your return policy:

```
   Example A:  "What is the return window?"  →  "You have 30 days."
   Example B:  "What is the return window?"  →  "We do not accept returns."
```

**What happens?** The model has no way to decide which one is right. It will **pick one at random** and tell your customer the wrong thing.

> ⚠️ **This is very hard to catch.** Both lines are perfectly valid JSONL. Both look fine on their own. The problem only appears when you compare them.

---

## 13.4 🔑 Where hallucinations come from

The instructor makes a point worth remembering.

> **A big reason models hallucinate is that part of their training data was simply wrong.**

The model is not inventing things for no reason. It learned from incorrect examples and is repeating what it learned.

```
   Wrong fact in training data  →  model learns the wrong fact
                               →  model states it confidently
                               →  we call this a hallucination
```

---

## 13.5 The data must match your real workload

> **Your training data should look like the requests you will actually get in production.**

Do not feed the model data that has nothing to do with your task.

```
   You are building:   a customer support bot for an online shop

   Useful data:        past support chats, your policy pages, your FAQ
   Not useful data:    random news articles, unrelated product manuals
```

> 📌 **Keep it focused on the behaviour you want from the model.** Extra irrelevant data does not help, and it can pull the model away from the task.

This is the same idea as **Part 11**, where irrelevant text in the context confuses the AI.

---

## 13.6 The safety check

Before data goes into training, you must remove anything that should not be there:

| Remove | Why |
|---|---|
| **Unsafe or inappropriate content** | The model will learn to produce it |
| **Sensitive data** | It can come back out in an answer |
| ⭐ **Personally identifiable information (PII)** | Names, cards, addresses. Same problem as Part 12 |
| **Anything that breaks your policy** | Legal and compliance risk |

### 📌 An honest point the lecture makes

> **This is hard to do automatically. It usually needs humans in the loop, checking by hand.**

An algorithm can only detect so much. Some of this work has to be done by people.

---

## 13.7 Guardrails are not a replacement for clean data

The lecture mentions **Amazon Bedrock Guardrails**. This is a **runtime** safety tool. It screens things **after** the model is already trained, when it is answering.

```
   TRAINING TIME                      RUNTIME
   ─────────────                      ───────
   Clean your data           vs       Bedrock Guardrails
   Fix it before it goes in           Catch bad output as it comes out
```

> 🔑 **The instructor's point: Guardrails exist, but do not rely on them to fix bad training data.** Keep the bad data out in the first place.

Guardrails are a filter on the way out. They do not remove the wrong fact the model has already learned.

---

## 13.8 Quick decision guide

```
  Situation                                        →  Answer
  ──────────────────────────────────────────────────────────────────────
  Format expected for fine-tuning data             →  ⭐ JSONL, prompt + completion
  Two checks every dataset must pass               →  structurally valid + semantically trustworthy
  Bad data in, bad model out                       →  "garbage in, garbage out"
  Worst data problem, and hardest to find          →  ⭐ contradictory examples
  A big cause of hallucinations                    →  incorrect training data
  Data has nothing to do with your task            →  remove it, keep data representative
  Remove PII and unsafe content                    →  before training, often needs humans
  Screen bad output at runtime                     →  Bedrock Guardrails (not a fix for bad data)
```

## 13.9 What matters for an AI focused DevOps engineer

> **This lecture is about building a checking process. That is a pipeline job, which makes it yours.**

| | |
|---|---|
| 🛠️ **Job** | ⭐ **Data validation belongs in the pipeline, as a gate.** Format checks, missing field checks, and duplicate detection can all run automatically before a training job starts. If the check fails, the training job does not run. This is the same shape as a CI check before a deploy |
| 🛠️ **Job** | 🚨 **Failing early saves real money.** A training or fine-tuning job costs GPU time. Catching a broken JSONL file in a 30 second validation step is much cheaper than finding it 4 hours into a training run |
| 🛠️ **Job** | **Treat the dataset as a versioned artefact.** You should be able to say which exact dataset version produced which model version. When a model behaves badly, the first question is "what data did it learn from". Without versioning, you cannot answer it |
| 🛠️ **Job** | **PII scanning before training is a platform control**, the same as the masking in Part 12. It should run on the data automatically, not depend on someone remembering |
| 🧠 **Context** | Understand **why contradictions are so damaging**, and why a format check will never find them. It explains why data review needs people, and why it takes time. Useful when someone asks why dataset preparation is taking so long |
| 🧠 **Context** | Know that **Guardrails are a runtime filter, not a data fix.** This comes up in real design discussions, where people assume Guardrails solve a training data problem |
| 📝 **Exam** | **JSONL with prompt and completion = fine-tuning format.** The two qualities: **structurally valid and semantically trustworthy.** **Garbage in, garbage out.** **Bedrock Guardrails = runtime screening.** And remove **PII and unsafe content before training** |

---
---

## Things to note (Section 3 exam traps)

**Amazon EMR**
- EMR is **managed Hadoop running on EC2**. But what matters is what runs on top: **Spark, HBase, Presto, Flink, Hive**.
- **Why it matters for ML:** use EMR when the data is **too big to prepare on one machine**. It spreads the preparation work across a cluster before training.
- **Three node types:** Master (manages the others, always exactly one), Core (**runs tasks and stores HDFS data**), Task (**runs tasks only, stores nothing, optional**).
- 🔑 **Task nodes are the Spot instance answer.** They hold no data, so losing one does no harm. Clue in the question: "reduce the cost of extra computing power".
- A **single node cluster** with only a master is allowed.
- **Transient cluster stops by itself after its steps finish, and saves money. Long-running cluster stops only when you stop it, and is for exploring data.**
- 🔑 **EMRFS lets you use S3 instead of HDFS.** This is *the* EMR storage fact.
- **HDFS is faster but temporary.** Shut down the cluster and the data is gone. **S3 and EMRFS keep the data.**
- **The default HDFS block size is 128 MB.**
- EMR **replaces a failed core node automatically.** You can **change the number of core nodes while the cluster is running**.
- You pay **per hour, plus the EC2 cost underneath**.
- Compare with **AWS Glue**: Glue is **serverless** and is the answer when a question says *"least operational overhead"*. EMR is the answer when you need **control, a specific tool (Spark, Hive, Presto, HBase), or big savings from Spot instances**.

**EMR Serverless**
- 🔑 The problem it solves: **you cannot guess how much Spark capacity you need, and if you guess too low the job runs out of memory and dies halfway through.** EMR Serverless works it out for you.
- 🚨 **It does NOT protect you from forgetting.** You must **delete the application** yourself. An idle application still costs money. This is a very likely trap.
- The steps are **all manual**: `create` → `start` → `stop` → **`delete`**. Nothing happens on its own.
- It is **not fully serverless like Lambda.** You still set executors, drivers and Spark settings. What you *do not* know is **how many** machines there are and **where** they are.
- 🔑 **Spark adds 10% extra memory.** Ask for **at least 10% more memory** than the job needs. The instructor says this could be on the exam.
- **Pre-initialized capacity** is a starting hint for heavy jobs. **Maximum capacity** is a safety limit against runaway cost.
- You need **two IAM things**: the user for the CLI, and a **job execution role** that can reach your S3 scripts and data, **Glue** for Spark SQL table information, and **KMS**.
- It runs in **one region, across several availability zones**.
- Scripts, data, output and logs all live in **S3**.
- Force HTTPS to S3 using the **`aws:SecureTransport`** policy condition.
- 📅 The lecture says **CLI only**. That was true when it was recorded, but it has changed. Do not memorise it.

**EMR on EKS**
- Run **Spark on Kubernetes (EKS)** without building a cluster. EMR manages it all.
- 🔑 The main benefit: **Spark shares resources with your other Kubernetes applications.** The hardware is used better, so **it costs less**.
- It supports **several Spark versions at the same time**.
- EMR **puts the work into a container**, deploys it on EKS, and handles **scaling, logging and monitoring**.
- Clue: the question mentions an **existing Kubernetes or EKS setup** plus Spark → **EMR on EKS**.

**Hadoop**
- Hadoop is **HDFS + YARN + MapReduce**, sitting on **Hadoop Core / Common**.
- **YARN means Yet Another Resource Negotiator.** It came in **Hadoop 2.0**. 🔑 It is what lets **tools other than MapReduce**, such as Spark, run on Hadoop.
- **Mapper changes and pulls out data. Reducer combines it.** Do not mix them up.
- HDFS is good for **holding temporary results** and for jobs with **a lot of random reading and writing**. It is still **temporary**.
- **MapReduce is mostly out of use now. Spark replaced it.**

**Apache Spark**
- 🔑 Spark is fast because it **keeps data in memory** and uses a **Directed Acyclic Graph (DAG)** to plan the steps in a smart order.
- ⚠️ **Spark is NOT for OLTP or simple batch jobs.** This is a common wrong answer option.
- Languages: **Java, Scala, Python, R**.
- How it is built: **Driver program (SparkContext) → Cluster manager (YARN or Spark's own) → Executors on the machines.**
- **RDD means Resilient Distributed Dataset.** It is the low level structure. **DataFrames and Datasets have mostly replaced RDDs** in modern Spark.
- **Spark SQL** is up to **100 times faster than MapReduce**. It has a cost based optimiser and columnar storage. It reads **JDBC, ODBC, JSON, HDFS, Hive, ORC and Parquet**, and it can use **HiveQL**.
- **Spark Streaming uses mini-batches**, so **the same code works for batch and for streaming**. Structured Streaming is **a table that never stops growing**, which you query using **time windows**.
- Spark Streaming reads from **Kafka, Flume, HDFS, Twitter, ZeroMQ and Kinesis** (through the **KCL**).
- ⚠️ **GraphX is about computer science graphs: points and the lines between them, like a social network. It is NOT about charts.** Charts are QuickSight.

**Spark MLlib** ⭐
- 🔑 The whole point: **machine learning algorithms rebuilt so they run across many machines.** scikit-learn runs on **one machine**. MLlib runs on **many**.
- Clue: **"train a model on a dataset too large for one machine"** → **Spark MLlib on EMR**.
- Know the list: **logistic regression, Naive Bayes, decision trees, regression, ALS (recommendations), K-Means, LDA (finding topics), SVD, PCA**.
- **ALS is the recommender. LDA finds topics.** These two pairs are often tested.
- MLlib also gives you **pipelines, feature transformation and saving models**.
- **Spark works with SageMaker.** The course covers this later.

**Feature Engineering** ⭐
- **A feature is a column you train on.** Feature engineering means **choosing, changing, repairing and creating** features.
- 🔑 **More features is NOT better.** This is the **curse of dimensionality**, and it is the most testable idea here.
- Too many dimensions cause two problems: **① the data becomes sparse**, so points are no longer near each other and patterns disappear, and **② training becomes very expensive**, because a neural network grows wide and deep and struggles to settle.
- Clue: **"high dimensionality", "too many features", "reduce dimensions"** → **PCA**.
- 🔑 **PCA and K-Means are both UNSUPERVISED.** No labels needed. Expect a direct question on this.
- ⚠️ **PCA gives you made-up components that you cannot name.** They hold the meaning of the original features, but they are not any one of them.
- PCA is the **mathematical** way. Choosing features yourself using subject knowledge is the **experience** way. Both can be right, depending on the wording.
- Clues for changing data: **very different number ranges → scale them**. **Text or category → encode it**. **Very uneven numbers → log transform**. **Two related columns → combine them into one**, which also reduces dimensions.
- Handling missing data is part of feature engineering and **directly affects model quality**. It is never just "delete the rows" by default.
- 📌 The exam leans on this topic **on purpose**, to favour people with real hands-on experience.

**TF-IDF & N-grams** ⭐
- **TF-IDF is Term Frequency divided by Document Frequency.** High TF (common in *this* document) plus low DF (rare *everywhere else*) means **the word is important here**.
- "Inverse" just means **dividing by DF is the same as multiplying by 1/DF**. Same maths.
- Common words like **"the", "a" and "and"** get a **low score** because they appear in every document. That is the whole mechanism.
- ⚠️ Use the **log of IDF**, because **word counts are spread exponentially**. Expect a question asking "why do we take the log?"
- 🔑 **TF-IDF is a bag of words method. Word order is ignored.** This is its known weakness.
- Other weaknesses: **synonyms, word forms, short forms, spelling mistakes**. Capital letters are handled by **making everything lowercase**.
- 🔑 **N-grams fix the bag of words problem.** Unigram is 1 word, **bigram is 2 words next to each other**, trigram is 3. A sentence with *W* words gives **W − N + 1** n-grams.
- 🚨 **Matrix size. AWS sample questions test this.** **Rows are documents. Columns are unique terms (unigrams plus bigrams, with duplicates removed across all documents).**
- Learn the worked example: `I love certification exams` and `I love puppies` → **5 unique unigrams plus 4 unique bigrams = 9 terms** → the matrix is **2 × 9**. Terms shared by both documents are counted **once**.
- A TF-IDF search engine: **work out all the scores in advance**, then at search time **sort documents by their score** for that word.
- 🔑 Why Spark and EMR: working out TF-IDF across a huge set of documents is a **large scale preparation job**, too big for one machine.

**EMR Studio lab**
- ⭐ **The layers: EMR Studio → Workspace → EMR Serverless application.** Studio is the shared workspace. **Workspace is the new name for the EMR Notebook.** The serverless application is the computing power.
- **EMR Studio lets several people work together** in one Studio.
- 💡 Notebooks on EMR **used to need an SSH tunnel** to a cluster machine. Studio removed that.
- 🚨 **You must use an IAM user, not root.** Studio adds the IAM permissions the serverless application needs, and **it cannot do that for the root user**.
- To use an S3 bucket other than the one created for you, you need **both** a **network path from the VPC to S3** and **IAM permissions**. Missing either one will fail.
- 🔑 **The preparation steps: load → name the columns → count empty rows → delete empty rows → Tokenizer → HashingTF → IDF.** Know the order.
- **Tokenizer** splits text into words. **HashingTF** turns words into numbers and gives you **TF only**. **IDF** finishes the TF-IDF score. 📌 HashingTF alone is **not** TF-IDF. This is a likely wrong answer option.
- 🔑 **TF-IDF needs numbers, not words.** That is why we tokenize and hash. The output is kept as a **sparse vector**, because most values are zero.
- At search time you must convert the search word using the **same model**, then sort the documents by that word's score.
- **One broken row out of many, so delete it.** The decision depends on *how much* data is missing, not on a fixed rule.
- 🚨 **Cleanup order, from the inside out: stop and delete the serverless application → delete the workspace → delete the studio.** You cannot delete an application that has not finished stopping. And **stopping is not deleting**. Idle resources still cost money.

**Imputing Missing Data** ⭐
- 🚨 **The biggest clue: if a question asks for the BEST way to fill missing data, it is almost never "mean replacement" and almost never "delete the rows".** Both are there to tempt you.
- **Mean replacement uses the average of the COLUMN**, never the row. Good points: fast, keeps the overall average, keeps all the rows.
- ⚠️ **Outliers or uneven data → use the MEDIAN instead of the mean.** The usual example: incomes pulled up by a few billionaires.
- 🔑 **The big weakness of mean replacement: it looks at one column at a time, so it misses the links between columns.** Remember the example: it will claim a **10 year old earns $50,000**.
- **Mean replacement does not work on categories.** The closest thing is **the most common value, called the mode**.
- 🚨 **Deleting rows can cause BIAS.** If there is a pattern in what is missing, for example **people with very high and very low incomes are the most likely to hide it**, then deleting quietly removes whole groups. Ask yourself: *is the missing data random, or is there a pattern?*
- Deleting is fine only when you have **lots of data**, **few affected rows**, and no bias risk. The single broken row in the Part 6 lab is a good example.
- **Copying a similar column**, such as putting the review summary into the empty full review, is better than deleting and costs nothing.
- 🔑 **KNN finds the K most similar rows and takes the average of their values.** Its advantage over mean replacement: **it uses the links between columns**. It is best for **numbers**. Categories are possible using **Hamming distance**, but that is not its strength.
- 🔑 **Deep learning is the choice for CATEGORY columns**, because neural networks are very good at sorting things into groups. The downside is that it is complex and needs a lot of tuning and computing power.
- **Multiple regression** on the other columns also works, and it can find straight or curved relationships.
- ⭐ **MICE means Multiple Imputation by Chained Equations. It is the most advanced method.** 📌 If MICE is one of the options for "best way to fill missing data", it is very likely correct.
- 🏆 **The real best answer is "get more and better data".** Filling in values only hides a gap you could not close.

**Handling Unbalanced Data** ⭐
- 🚨 **"Positive" means the thing you are looking for, NOT something good.** In fraud detection, **fraud is the positive case**. Do not let the word confuse you.
- The main problem: if fraud is **0.01%** of the data, a model can say "not fraud" every time, claim **99.99% accuracy**, and find nothing. 🔑 **High accuracy can hide a useless model.**
- 📌 This is mostly a problem with **neural networks**.
- **Oversampling** means **copying** rare rows at random. It is rough, but it really does work with neural networks.
- **Undersampling** means **deleting** common rows. ⚠️ **Usually the wrong answer, because you are throwing away information.** It is only sensible as a **way to deal with too much data for your machines**. Even then, **adding more computing power is the better fix**.
- ⭐ **SMOTE means Synthetic Minority Over-sampling TEchnique.** It **creates new** rare rows by running **KNN** on each rare row and taking the **average of its neighbours**. The lecture also says it removes some common rows.
- 🔑 **SMOTE is better than plain oversampling** because the new rows are *made up but based on real data*, not exact copies. If SMOTE is an option for unbalanced data, it is very likely correct.
- 🧠 **KNN appears twice:** filling missing data (Part 7) and SMOTE (Part 8). The same idea both times: find similar rows and average them.
- **Changing the threshold** is a separate tool. Models give a **probability**, and you choose the cut-off.
- 🔑 **RAISE the threshold → fewer false alarms, but you miss more real cases. LOWER the threshold → more false alarms, but you miss fewer real cases.** You can never improve both.
- 🚨 The decision depends on **which mistake costs more, a false alarm or a missed case**. That is a business decision. For fraud, missing real fraud usually costs more than a false alarm.

**Handling Outliers** ⭐
- **Variance is σ², the average of the squared differences from the mean.** **Standard deviation is σ, the square root of the variance.** 🔑 That is why variance is written as *sigma squared*.
- The differences are **squared** so that **minus numbers do not cancel out plus numbers**, and so that **outliers stand out more**.
- Learn this worked example: `1, 4, 5, 4, 8` → mean **4.4**, variance **5.04**, σ **2.24** → **1 and 8 are the outliers**.
- 🔑 **You find outliers by how many standard deviations they are from the mean.** But **the cut-off, 1σ or 2σ or 3σ, is your decision**, not a rule.
- **Box and whisker plots say an outlier is anything beyond 1.5 times the interquartile range (IQR).** Remember the **1.5**.
- ⭐⭐ **Random Cut Forest is the AWS algorithm for finding outliers.** It is in **QuickSight, Kinesis Data Analytics and SageMaker**. 🚨 The instructor says AWS is "really proud" of it. **If RCF is an option on an outlier question, it is very likely the answer.**
- 🔑 **Remove outliers only when they do not belong to what you are modelling**, such as bots and attack traffic in web logs, or heavy users who would control a recommender.
- 🚨 **Do NOT remove outliers just to make the numbers look nicer.** If someone asked for the **mean** US income, the billionaires belong in it. If they wanted a number outliers could not affect, they would have asked for the **median**.
- 📌 In the demo, his function used the **median** as the centre, not the mean. This is because the mean is itself spoiled by the outlier you are looking for.

**Binning, Transforming, Encoding, Scaling, Shuffling** ⭐
- **Binning turns numbers into categories by range**, for example ages 20 to 29 become "20s".
- 🔑 **The only good reason to bin is uncertainty or error in the measurement.** Binning just to suit a category model **throws information away**.
- ⭐ **Quantile binning gives groups with an EQUAL NUMBER of rows**, based on position in the spread. That one fact is the whole question.
- **Transforming** means applying a function to a feature. **Data that grows exponentially → take the log** to make it straight. This idea now appears three times: Parts 4, 5 and 10.
- 🔑 **The YouTube example: for a number feature `x` they also feed in `x²` and `√x`**, to catch trends that grow **faster** or **slower** than a straight line. Note that they **add** features instead of replacing them, which costs them more dimensions.
- ⭐⭐ **One-hot encoding. The instructor says you will probably see it on the exam.** One slot for each category, a **single `1`**, and zeros everywhere else. The digit `8` out of 0 to 9 becomes `0 0 0 0 0 0 0 0 1 0`, which is the **ninth** slot because counting starts at 0.
- 🔑 **Why one-hot: a neuron is on or off.** And a plain category number would wrongly suggest an order, as if 8 were bigger than 1.
- **Scaling:** most models need similar number ranges, and neural networks prefer data **spread around zero**. Without scaling, **big numbers like income 50,000 control the model over small ones like age 30**, for no good reason.
- 📌 **Decision trees are the exception. They do not really care about scale.**
- **`MinMaxScaler`** in the scikit-learn **preprocessing** module is the standard tool.
- 🚨 **If the model predicts a NUMBER, you must undo the scaling on the output**, or the answer means nothing.
- **Shuffling** removes any **hidden pattern left by the order the data was collected in**. It is cheap, easy to forget, and it has saved genuinely bad models.

**Tokenization & Text Preprocessing for AI** ⭐
- **Tokenization turns text into numbers** that a model can use. Models do maths, not words.
- 🔑 **A token is NOT a word.** It can be a **word, a subword, a phrase, or a unit that only that model uses**. Whatever carries the meaning. This is the single most testable line.
- **Tokens are turned into embedding vectors** that hold the meaning of the token.
- The example to remember: **`afib` split into `a` and `fib`**, two tokens with unrelated meanings, when it should have been one medical term. Special subject words are where general tokenizers do badly.
- 🔑 **Your choice of tokenizer changes two things: how the model behaves, and the token count. And you pay per token.** Both halves matter.
- Text preparation: **make it lowercase**, **remove unwanted characters**, and ⭐ **remove text that is not relevant**. Irrelevant text **confuses the AI** and costs money.
- For your own subject: **add training examples for your own quirks**, and make sure **rare cases appear enough**. This is the same idea as unbalanced data in Part 8.
- ⭐ **The stated goal: make the training data a fair and useful sample WITHOUT changing what it means.**
- **SageMaker Data Wrangler has a tokenization feature**, plus the other transforms. Most AI models also tokenize inside.
- 📌 **The exam tests ideas, not console steps.** The instructor says this directly, because the SageMaker screens change often.
- ⚠️ *Real world note, not the exam answer:* **do not make text lowercase for modern LLMs.** Capital letters carry meaning, and modern tokenizers know about them.

**Data Masking and Anonymization** ⭐
- **Masking hides part of a value**, such as showing only the **last four digits** of a card number or an ID number. Passwords shown as dots are masking too.
- ⭐ **Two AWS services have built-in masking: Glue DataBrew and Amazon Redshift.** Learn this pair.
- Redshift uses a **masking policy**, created with `CREATE MASKING POLICY`. 📌 **The instructor says the SQL itself will not be tested.**
- **Anonymization replaces the value with something that cannot be traced back.** It is not the same as masking.
- The **four anonymization methods**: **random replacement**, **shuffling a column**, **encryption**, and **hashing**.
- 🔑 **Shuffling mixes values inside one column**, so the real values are still there but nobody is matched to their own.
- 🔑 **Encryption is deterministic or probabilistic. Deterministic gives the same output every time, so you can still match rows. Probabilistic gives a different output every time, so it is safer but you cannot match rows.**
- **Hashing** runs the value through a hash function. 📌 Two inputs can give the same hash, which is called a collision. The lecture says this adds to the anonymity.
- 🏆 **The best answer is usually: do not have the data at all.** Delete it during ETL, or never import it. **The safest personal data is personal data you never collected.**
- ⚠️ *Real world note, not the exam answer:* **a plain hash is weak for card numbers and ID numbers**, because an attacker can hash every possible value and look yours up. Use a **salted hash** or **tokenization** instead.

**Validating Training Data for AI Models** ⭐
- ⭐ **Good training data must be two things: structurally valid (right format) and semantically trustworthy (correct meaning).** A file can pass the format check and still be full of wrong facts.
- ⭐ **The fine-tuning format to remember: JSONL, with a `prompt` field and a `completion` field.** JSONL means one JSON object per line.
- A **completion** is just the high quality answer you want the model to learn for that prompt.
- Bad data to look for: **malformed data, missing fields, duplicates, contradictory information, mislabeled information, poor quality information**.
- 🔑 **"Garbage in, garbage out."** Train on bad data and you get a bad model.
- 🔑 **Contradictory examples are the worst problem.** Two examples that disagree leave the model with no way to choose, so it **picks one at random**. The lecture's example: one line says the return window is 30 days, another says returns are not accepted.
- ⭐ **A big cause of hallucinations is that part of the training data was simply incorrect.** The model learned a wrong fact and repeats it confidently.
- **Keep the dataset representative of your production workload.** Remove data that is not relevant to the task. Same idea as the irrelevant text warning in Part 11.
- **Before training, strip out unsafe content, inappropriate content, sensitive data, PII, and anything against policy.**
- 📌 **This screening usually needs humans in the loop.** The lecture says an algorithm can only detect so much.
- 🔑 **Bedrock Guardrails is a RUNTIME safeguard.** It screens output after the model is trained. **It is not a fix for bad training data.** Keep the bad data out in the first place.
- 📌 **The exam wants the high level ideas here, not detail.** The instructor says this directly.
