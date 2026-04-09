# 🚀 AWS Sales Data ETL Pipeline (S3 + Glue)

## 📌 Project Overview

This project demonstrates an **end-to-end ETL pipeline** using AWS services.
It processes raw sales data from Amazon S3, transforms it using AWS Glue (PySpark), and stores the cleaned data back in S3 in **Parquet format with partitioning**.

---

## 🏗️ Architecture

```
Raw CSV (S3) 
   ↓
AWS Glue Crawler (Schema Detection)
   ↓
AWS Glue ETL Job (PySpark Transformation)
   ↓
Processed Data (S3 - Parquet, Partitioned)
```

---

## 🛠️ Technologies Used

* **Amazon S3** → Data storage
* **AWS Glue** → ETL processing
* **Glue Crawler** → Schema detection
* **PySpark** → Data transformation
* **Parquet** → Optimized storage format

---

## 📂 Project Structure

```
aws-sales-etl/
│── data/
│   └── sales.csv
│── scripts/
│   └── glue_etl.py
│── architecture.png
│── README.md
```

---

## 📊 Architecture diagram
<img width="1536" height="1024" alt="AWS Sales Data ETL Pipeline diagram" src="https://github.com/user-attachments/assets/303b8793-b888-4d20-b48b-5909c1de816b" />

```


---


### 🔹 Step 6: PySpark Script

```python
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from pyspark.sql.functions import col, to_date

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session

# Read data from Glue Catalog
df = glueContext.create_dynamic_frame.from_catalog(
    database="sales_db",
    table_name="sales"
).toDF()

# Remove null values
df = df.dropna()

# Add total_price column
df = df.withColumn("total_price", col("price") * col("quantity"))

# Convert date format
df = df.withColumn("date", to_date(col("date"), "yyyy-MM-dd"))

# Write to S3 (Parquet format with partitioning)
df.write.mode("overwrite").partitionBy("date").parquet(
    "s3://sales-etl-project/processed-data/"
)
```

---

### 🔹 Step 7: Run Job

* Execute Glue Job
* Wait for status: **Succeeded**

---

### 🔹 Step 8: Verify Output

Check S3:

```
processed-data/date=2026-04-01/
processed-data/date=2026-04-02/
```

---

## 📈 Key Features

✔️ Serverless ETL using AWS Glue
✔️ Data cleaning and transformation
✔️ Partitioned data for performance optimization
✔️ Columnar storage using Parquet

---

## 🧠 Learning Outcomes

* Hands-on experience with AWS Glue
* Understanding of ETL pipelines
* Working with PySpark in cloud
* Data partitioning strategies

---

## 🚀 Future Enhancements

* Add **EventBridge trigger** for automation
* Integrate **Athena for querying**
* Add **data validation checks**
* Use **Glue Workflows** for orchestration

---

## 🙌 Author

**Sharath Naik**
Data Engineer | AWS | PySpark | SQL

---

## ⭐ If you like this project

Give it a ⭐ on GitHub and share your feedback!
