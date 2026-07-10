# StayNest Data Engineering Challenge (Session 6)

Welcome to my submission for the **StayNest Challenge**, the PySpark Deep Dive assignment in the **Codebasics Live Data Engineering Bootcamp**.

This repository contains robust Databricks notebooks and Python scripts demonstrating fluency with the PySpark DataFrame API and Spark SQL to process hotel booking data for StayNest.

---

## 📌 Project Overview & Objectives

As StayNest's hotel bookings have grown, the old single-machine scripts began to struggle, prompting the data team to move analytics onto Spark, running on Databricks. This project builds a PySpark pipeline architecture to answer key business questions efficiently. The main goals are:

1. **Data Reading & Inspection:** Loading CSV datasets into PySpark DataFrames and examining schemas and statistics.
2. **Transformations & Filtering:** Applying conditions and creating derived columns (e.g., GST calculation, tier categorization) for downstream analysis.
3. **Aggregations & Joins:** Grouping data by city and performing inner, left, and left anti joins to combine bookings with hotel and customer dimensions.
4. **Spark SQL & Window Functions:** Utilizing temporary views and window functions (`row_number()`) to identify top-performing hotels per city.
5. **Data Lake Storage:** Writing the finalized city-revenue results into Parquet and Delta tables.

---

## 🛠️ Data Infrastructure & Execution

The solutions inside this repository transform raw hotel bookings data into clean analytical tables:
* **Databricks:** All tasks run on Databricks Free Edition (serverless) utilizing PySpark.
* **Storage:** Data is uploaded to a Databricks Volume and read directly into DataFrames.
* **Formats:** Output tables are stored as efficient columnar formats (Parquet) and transactionally safe Delta tables.

---

## 🚀 Engineering Principles Applied

Across these scripts, I focus on:
* **Idiomatic PySpark:** Utilizing `col()` references, chained transformations, and ensuring actions are only called when necessary to optimize the Spark DAG execution.
* **SQL and DataFrame Interoperability:** Mixing programmatic DataFrame API with `spark.sql()` queries to handle complex windowing effectively.
* **Pipeline Chaining:** Building single, readable chains of operations (filter -> join -> group -> aggregate -> order) for robust performance.

---

## 📂 Repository Layout

* `StayNest_S06_assignment_notebook.ipynb` - The full Databricks notebook with executed PySpark code.
* `StayNest_S06_assignment_notebook.py` - The Python source version of the notebook.
* `writeup.md` - Technical write-up detailing the architectural decisions and logic explanations.

---

## 📝 Interactive Assignment Directory

### 📅 Week 3, Assignment 2: PySpark Deep Dive

| Question | Business Objective | Technical Documentation | Python Script | Jupyter Notebook (with Outputs) |
| :---: | :--- | :---: | :---: | :---: |
| **All Tasks** | PySpark Data Processing | [📄 View Architecture](./writeup.md) | [💻 View Script](./StayNest_S06_assignment_notebook.py) | [📓 View Notebook](./StayNest_S06_assignment_notebook.ipynb) |
