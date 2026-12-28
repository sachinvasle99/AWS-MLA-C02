# Section 4 – Amazon SageMaker

> ⚠️ **Note:** I guessed the section number and title. Tell me the real ones from your course and I will rename this file.

**Parts in this section**
1. [The SageMaker Name Change](#1-the-sagemaker-name-change) — SageMaker AI vs SageMaker Unified Studio
2. [What SageMaker Is, and How Training and Deployment Work](#2-what-sagemaker-is-and-how-training-and-deployment-work) — the lifecycle, S3 and ECR, endpoints, notebooks vs console
3. [SageMaker AI Domains](#3-sagemaker-ai-domains) — user profiles, spaces, shared spaces, the two VPCs

> These notes cover only the lectures I did not already know. So the part numbers are mine, not the course lecture numbers.

---
---

# 1. The SageMaker Name Change

> This is a short note, not a full lecture. But it matters, because **the name in the AWS console is no longer the name you learned**.

---

## 1.1 What changed

In **2025, AWS renamed the service you need for this exam.**

```
   OLD NAME                 NEW NAME
   ────────                 ────────
   SageMaker        →       SageMaker AI
```

So when you open the AWS console and look for it, **search for "SageMaker AI"**, not "SageMaker".

---

## 1.2 The confusing part

The name "SageMaker" on its own was **not retired**. AWS gave it to a different product.

| What you click | What you get |
|---|---|
| **SageMaker AI** | ⭐ The service this exam is about. Training jobs, notebooks, endpoints, built-in algorithms |
| **SageMaker** (plain) | **SageMaker Unified Studio**, also called the **SageMaker Platform**. A wrapper around SageMaker plus **Amazon DataZone** |

So if you click the plain "SageMaker" link, you land somewhere else and the screens will not match what the course shows you.

---

## 1.3 🔑 What this means for the exam

> **The exam only covers SageMaker AI at this time.**

You do not need SageMaker Unified Studio or Amazon DataZone for this exam.

```
   SageMaker AI                →  ⭐ on the exam, study this
   SageMaker Unified Studio    →  not on the exam
   Amazon DataZone             →  not on the exam
```

---

## 1.4 What matters for an AI focused DevOps engineer

| | |
|---|---|
| 🛠️ **Job** | **Know that both exist, so you open the right one.** If a teammate says "it is in SageMaker" and you land in Unified Studio, you will not find their training job. The two have different consoles |
| 🧠 **Context** | **Unified Studio is a wrapper, not a replacement.** It puts SageMaker and DataZone (a data catalog and governance tool) behind one front door. The real training and hosting underneath is still SageMaker AI |
| 📝 **Exam** | ⭐ **The exam covers SageMaker AI only.** If you see Unified Studio or DataZone in an answer option, it is almost certainly not the one |

---
---

# 2. What SageMaker Is, and How Training and Deployment Work

---

## 2.1 What SageMaker is

> **SageMaker is Amazon's service for machine learning.**

Two things the lecture wants you to understand about it:

**1. It is older than generative AI, and broader than it.**

SageMaker was built before generative AI became popular. It handles **traditional machine learning** and **deep learning** as well.

```
   Can SageMaker do generative AI?   →  Yes
   Is it the best choice for it?     →  Often no. AWS has services
                                        built specifically for that
```

**2. It covers the whole machine learning lifecycle, not just training.**

People think SageMaker is only about algorithms. It is not. It covers every stage:

```
   ①  Fetch the data
   ②  Clean and prepare the data
   ③  Train the model
   ④  Evaluate the model
   ⑤  Deploy the model
   ⑥  Watch how it does in production
```

> 🔑 **The point to remember: SageMaker is built for the entire workflow around machine learning, not only the training step.**

---

## 2.2 ⭐ How training and deployment fit together

This is the main diagram of the lecture. Read it from the **bottom up**, because that is the order things actually happen.

```
     ECR                                                  S3
  (the code)                                        (the data + results)
      │                                                    │
      │  training image            training data           │
      └──────────────────┐      ┌───────────────────────────┘
                         ▼      ▼
                   ┌──────────────────┐
                   │    TRAINING      │
                   └────────┬─────────┘
                            │  produces model artifacts
                            ▼
                   ┌──────────────────┐
                   │   S3  (saved)    │
                   └────────┬─────────┘
                            │
      ┌─────────────────────┘
      │  inference image from ECR  +  artifacts from S3
      ▼
   ┌──────────────────┐      ┌─────────────┐      ┌──────────────┐
   │  DEPLOYED MODEL  │ ◄──  │  Endpoint(s)│ ◄──  │  Client app  │
   └──────────────────┘      └─────────────┘      └──────────────┘
                              one or many,          asks for a
                              so it can scale       prediction
```

### The same thing as a list, bottom up

| Step | What happens |
|---|---|
| 1 | **Training code** is stored as a container image in **ECR** |
| 2 | **Training data** is read from **S3** |
| 3 | Training runs, and produces **model artifacts** |
| 4 | Those artifacts are saved back to **S3** |
| 5 | **Inference code** (also a container image in **ECR**) is used to deploy the model |
| 6 | The deployed model sits behind one or more **endpoints** |
| 7 | Your **client app** calls an endpoint and gets a prediction |

### 🔑 The two AWS services to remember

> **S3 holds the data and the model artifacts. ECR holds the code, as container images.**

This split appears everywhere in SageMaker.

| Service | What it holds |
|---|---|
| **Amazon S3** | Training data, and the trained **model artifacts** |
| **Amazon ECR** (Elastic Container Registry) | The **training code** image, and the **inference code** image |

### 📌 Two different code images

A point that is easy to miss: **training code and inference code are separate images.**

| Image | What it does |
|---|---|
| **Training image** | Learns from the data and produces the artifacts |
| **Inference image** | Loads the artifacts and answers prediction requests |

They are different jobs, so they are different containers.

---

## 2.3 What a "model artifact" actually is

The lecture uses this phrase a lot, so it helps to be clear.

> **A model artifact is the output of training. It is the thing the model learned, saved as a file.**

It is **not** the code. The code is in ECR. The artifact is the learned result, and it goes to S3.

```
   Training code  +  Training data   →   Model artifact
   (in ECR)          (in S3)              (saved to S3)
```

When you deploy, the inference container **downloads the artifact from S3** and uses it to answer questions.

---

## 2.4 Two ways to drive SageMaker

The lecture says you can do all of this in **two ways**. You do not have to pick one forever.

### ① From a SageMaker notebook, using Python

A **SageMaker notebook** is an ordinary **Jupyter notebook**. SageMaker runs it for you on an **EC2 instance**, started from the console.

What you get in it:

| | |
|---|---|
| **Built-in access to S3** | No setup needed to read your data |
| **Libraries already installed** | scikit-learn, Spark, PySpark, TensorFlow |
| **Built-in algorithms** | A set of ready-made models AWS provides |

From that one notebook you can write Python that does the whole lifecycle:

```
   process data  →  train  →  tune  →  deploy
```

> 🔑 **You can start training instances of whatever size you need from inside the notebook.** The notebook itself is small. The training runs on separate, bigger machines.

### ② From the AWS console, with no code

> **The instructor says this plainly: you do not have to write Python to use SageMaker.**

From the console you can:

- Create a **training job**
- Pick one of the **built-in algorithms**
- Point it at your **training data in S3**
- Train and deploy, all from the screen

---

## 2.5 Quick decision guide

```
  Question                                         →  Answer
  ──────────────────────────────────────────────────────────────────────
  Where is the training data?                      →  ⭐ S3
  Where are the trained model artifacts?           →  ⭐ S3
  Where is the training code?                      →  ⭐ ECR (container image)
  Where is the inference code?                     →  ⭐ ECR (container image)
  What does the client app talk to?                →  an endpoint
  Why more than one endpoint?                      →  to scale out
  What runs a SageMaker notebook?                  →  an EC2 instance
  Must I write Python to use SageMaker?            →  No. The console can do it
  Does SageMaker only do training?                 →  No. The whole ML lifecycle
```

## 2.6 What matters for an AI focused DevOps engineer

> **This lecture is mostly architecture, which makes almost all of it useful to you.**

| | |
|---|---|
| 🛠️ **Job** | ⭐ **The S3 and ECR split is the shape of every SageMaker job you will ever run.** It also tells you what IAM permissions a training job needs: **read from an S3 bucket, pull from an ECR repository, write artifacts back to S3**. Most "my training job failed to start" problems are one of those three |
| 🛠️ **Job** | **Training code ships as a container image.** You already know how to build, tag and push images. That skill moves across directly. A custom SageMaker algorithm is a container that follows AWS's rules for where to read input and write output |
| 🛠️ **Job** | **An endpoint is a long-running hosted service, and it bills while it exists.** Same trap as the EMR Serverless application in Section 3. An idle endpoint still costs money. Endpoint cleanup belongs in your teardown process |
| 🛠️ **Job** | 🚨 **Endpoints are where scaling and reliability live.** "One or many endpoints to scale out" means autoscaling, instance choice, and whether you need a GPU for inference. That is your decision, not the data scientist's |
| 🧠 **Context** | Know that **training and inference use different images**. It explains why a model that trained fine can still fail to deploy. The two containers have different dependencies |
| 🧠 **Context** | **A notebook is a control panel, not a training machine.** People assume the notebook does the work. It does not. It starts separate training instances. This matters when someone asks for a huge notebook instance that they do not need |
| 📝 **Exam** | ⭐ **S3 = data and model artifacts. ECR = training and inference code.** **Client → endpoint → model.** **SageMaker covers the whole lifecycle, not just training.** **You can use it from a notebook with Python, or from the console with no code** |

---
---

# 3. SageMaker AI Domains

> **Before you can do anything in SageMaker AI, you must create a Domain.** Everything you do lives inside one.

---

## 3.1 What a Domain is

> **A Domain is an organisational unit. It holds everything you do in SageMaker AI.**

Think of it as the box that everything else sits inside: your users, their applications, their workspaces, the shared workspaces, and the network underneath.

### What a Domain is made of

| Part | What it is |
|---|---|
| **An EFS volume** | Shared file storage. 📌 **Optional now.** Quick setup does **not** create one unless you ask |
| **A list of authorised users** | Who is allowed into this Domain |
| **Configuration settings** | Domain level settings, including policy settings and **VPC settings** |

> 📌 If you do have an EFS volume, **SageMaker divides it up** between your users and the shared resources.

---

## 3.2 ⭐ The structure inside a Domain

```
   ┌──────────────────────────────────────────────────────────┐
   │  DOMAIN                                                  │
   │  (users, settings, VPC config, optional EFS volume)      │
   │                                                          │
   │   ┌────────────────┐      ┌────────────────┐             │
   │   │ USER PROFILE   │      │ USER PROFILE   │             │
   │   │   "Sachin"     │      │   "Priya"      │             │
   │   └───────┬────────┘      └───────┬────────┘             │
   │           │                       │                      │
   │     personal apps            personal apps               │
   │     (SageMaker Studio)       (SageMaker Studio)          │
   │           │                       │                      │
   │       ┌───▼───┐               ┌───▼───┐                  │
   │       │ SPACE │               │ SPACE │   private        │
   │       │  EBS  │               │  EBS  │   workspace      │
   │       └───────┘               └───────┘                  │
   │                                                          │
   │   ┌──────────────────────────────────────────┐           │
   │   │  SHARED SPACE                            │           │
   │   │  own storage + a communal IDE            │           │
   │   │  anyone in the Domain can work here      │           │
   │   └──────────────────────────────────────────┘           │
   └──────────────────────────────────────────────────────────┘
```

---

## 3.3 User Profiles

> **A User Profile is one person using the Domain.**

Anything in the UI that belongs to a person is tied to their profile.

A User Profile **owns personal applications**. For example, you start a **SageMaker Studio** application to train and deploy your models.

---

## 3.4 Spaces. Where your notebooks actually run

> **Your notebooks run in a Space. Each Space gets its own EBS volume.**

That EBS volume is your **private workspace**. You do not have to share everything you are doing.

### 🔑 The storage split to remember

| Storage | Who it belongs to |
|---|---|
| **EBS** | One **Space**. Private to that space |
| **EFS** (if turned on) | A **private home folder that follows you between your Spaces** |

So if EFS is on, you can move from one Space to another and your home folder comes with you. The EBS volume does not.

You can still share things with other users in the Domain, such as your **training data** or your **notebooks**.

---

## 3.5 Shared Spaces

> **A Shared Space is one space, with its own storage, that anyone in the Domain can use.**

It comes with a **communal IDE application**, so several people can work in the same place at the same time.

```
   Space          →  yours.    Private EBS volume.
   Shared Space   →  everyone's. Own storage. Shared IDE.
```

---

## 3.6 ⭐ How VPCs work with a Domain

This is the part the lecture calls a "finer point", and it is the most likely exam question in this lecture.

### The default: TWO VPCs

> **When you create a Domain, by default it gets two VPCs.**

| VPC | Who manages it | What it is for |
|---|---|---|
| **VPC 1** | ⭐ **SageMaker AI manages it for you** | Traffic to and from the **public internet** |
| **VPC 2** | ⭐ **You provide this one** | **Encrypted traffic to your EFS volume**. Your private data |

```
   ┌──────────────────────┐        ┌──────────────────────┐
   │  SageMaker's VPC     │        │  YOUR VPC            │
   │  managed by AWS      │        │  you must specify it │
   │                      │        │                      │
   │  → the internet      │        │  → your EFS volume   │
   │                      │        │     (private data)   │
   └──────────────────────┘        └──────────────────────┘
```

### What you must provide for your own VPC

| Setting | What the lecture says |
|---|---|
| **Subnets** | 📌 **Generally you want all of them** |
| **Security groups** | Whichever ones you want attached |

### The other option: VPC only mode

> **You can choose "VPC only" when you create the Domain.** This removes the SageMaker managed internet VPC completely.

```
   DEFAULT          →  two VPCs. One for the internet (AWS manages it),
                       one of yours for private data

   VPC ONLY   ⭐    →  everything goes through YOUR VPC.
                       You control exactly what it can reach
```

> 🔑 **Why choose VPC only? To get finer control over what the Domain is allowed to access.** This is the answer when a question mentions tight network control, or no public internet access.

---

## 3.7 ⚠️ Where the lecture leaves something out

**"VPC only" mode will break things unless you add VPC endpoints.**

The lecture presents VPC only as a simple switch. In real use it is not.

> **When you cut off the internet, SageMaker can no longer reach the AWS services it needs** — S3 for your data and artifacts, ECR for the container images, and the SageMaker API itself.

The fix is **VPC endpoints**, also called **PrivateLink**. These give your VPC a private path to those services without using the internet.

```
   VPC only, no endpoints   →  notebooks will not start,
                               training jobs cannot pull images

   VPC only + VPC endpoints →  works, and stays off the internet
```

> 📌 **For the exam, "VPC only gives you tighter control" is the right idea.** In real work, remember the endpoints, or nothing will run.

---

## 3.8 Quick decision guide

```
  Question                                          →  Answer
  ──────────────────────────────────────────────────────────────────────
  What must exist before anything else?             →  ⭐ a Domain
  What represents one person?                       →  a User Profile
  Where do notebooks run?                           →  a Space
  What storage does a Space get?                    →  ⭐ its own EBS volume
  What follows you between Spaces?                  →  the EFS home folder (if EFS is on)
  Several people working in one place?              →  a Shared Space (own storage + shared IDE)
  How many VPCs by default?                         →  ⭐ two
  Which VPC does AWS manage?                        →  the one for internet traffic
  What is YOUR VPC used for?                        →  encrypted traffic to your EFS
  What must you give for your VPC?                  →  subnets (usually all) + security groups
  No public internet, tight control?                →  ⭐ VPC only mode
```

## 3.9 What matters for an AI focused DevOps engineer

> **This whole lecture is platform setup. It is your job, not the data scientist's.**

| | |
|---|---|
| 🛠️ **Job** | ⭐ **You are the one who creates the Domain.** Users, VPC, subnets, security groups and policy settings are all set here, before any data scientist can start. Getting it wrong blocks the whole team |
| 🛠️ **Job** | 🚨 **VPC only mode plus missing VPC endpoints is a classic support ticket.** "My notebook will not start" or "the training job cannot pull the image" usually means the VPC cannot reach **S3, ECR or the SageMaker API**. Check the endpoints first |
| 🛠️ **Job** | **Each Space has its own EBS volume, and EBS costs money while it exists.** Many users, many Spaces, many volumes. Unused Spaces are quiet, ongoing cost. The same teardown lesson as EMR Serverless and endpoints |
| 🛠️ **Job** | **User Profiles are where access control lives.** Each profile can have its own execution role. That is how you stop one team reading another team's S3 bucket from inside Studio |
| 🧠 **Context** | Understand **EBS vs EFS here**: EBS is tied to one Space, EFS follows the user. When someone says "my files disappeared when I switched Space", this is the reason |
| 🧠 **Context** | Know that **Shared Spaces exist**, so you can point a team there instead of letting them pass notebooks around by hand |
| 📝 **Exam** | ⭐ **A Domain holds users, applications, shared spaces and network settings.** **Two VPCs by default: one AWS-managed for the internet, one of yours for EFS traffic.** **VPC only mode removes the internet one.** **Each Space gets its own EBS volume.** **EFS is optional now** |

---
---

## Things to note (Section 4 exam traps)

**The SageMaker Name Change** ⭐
- In **2025 AWS renamed SageMaker to "SageMaker AI"**. That is the name to look for in the console.
- ⭐ **Plain "SageMaker" now takes you to SageMaker Unified Studio**, also called the SageMaker Platform. It is a **wrapper around SageMaker plus Amazon DataZone**.
- 🔑 **The exam only covers SageMaker AI.** Unified Studio and DataZone are not tested.
- 📌 Older study material and older AWS docs still say just "SageMaker". In almost every case that means **SageMaker AI**.

**What SageMaker Is, and How Training and Deployment Work** ⭐
- **SageMaker is Amazon's machine learning service.** It is **older and broader than generative AI**. It handles traditional ML and deep learning too.
- ⭐ **It covers the whole ML lifecycle**, not just training: fetch data, clean and prepare it, train, evaluate, deploy, and watch it in production.
- ⭐⭐ **The split to memorise: S3 holds the DATA and the MODEL ARTIFACTS. ECR holds the CODE, as container images.**
- **Training code** is a container image in **ECR**. **Training data** is read from **S3**. The output is **model artifacts**, saved back to **S3**.
- **Inference code** is a **separate** container image in **ECR**. 📌 Training and inference use **two different images**.
- 🔑 **A model artifact is what training produced.** It is the learned result saved as a file. It is not the code.
- **The request path: client app → endpoint → deployed model.** There can be **many endpoints**, so it can scale out.
- **A SageMaker notebook is a Jupyter notebook running on an EC2 instance.** It comes with **S3 access** and libraries like **scikit-learn, Spark, PySpark, TensorFlow**, plus the **built-in algorithms**.
- 🔑 **The notebook does not do the training.** From it you **start separate training instances** of whatever size you need.
- ⭐ **You do not have to write Python.** The instructor says this directly. You can create a training job, pick a built-in algorithm and point it at S3 data **entirely from the console**.

**SageMaker AI Domains** ⭐
- ⭐ **You must create a Domain before you can do anything in SageMaker AI.** Everything lives inside it.
- **A Domain is an organisational unit.** It holds your **users, their applications, shared workspaces, and the network settings** underneath.
- A Domain contains: an **EFS volume** (📌 **optional now** — Quick setup does not create one unless you ask), a **list of authorised users**, and **configuration settings** including policy and VPC settings.
- **A User Profile is one person.** Anything user-centric in the UI is tied to the profile. A profile **owns personal applications**, such as SageMaker Studio.
- ⭐ **Notebooks run in a Space, and each Space gets its OWN EBS volume.** That is your private workspace.
- 🔑 **EBS vs EFS: the EBS volume belongs to one Space. The EFS home folder FOLLOWS YOU between Spaces** (only if EFS is turned on).
- **A Shared Space** is one space with its own storage that **anyone in the Domain** can use, plus a **communal IDE application** so people work together.
- ⭐⭐ **By default a Domain gets TWO VPCs.** One is **managed by SageMaker AI** and handles **public internet** traffic. The other is **your own VPC**, used for **encrypted traffic to your EFS volume** (your private data).
- For your own VPC you must specify the **subnets** (📌 generally all of them) and the **security groups**.
- ⭐ **"VPC only" mode removes the SageMaker managed internet VPC.** All traffic then goes through **your** VPC, giving you **finer control over what it can reach**. This is the answer for tight network control or no public internet.
- ⚠️ *Real world note, not the exam answer:* **VPC only mode breaks unless you add VPC endpoints (PrivateLink)** for **S3, ECR and the SageMaker API**. Without them, notebooks will not start and training jobs cannot pull images.
