# Smart Metro Monitoring & Analytics Platform

## Project Overview
A DEPI graduation project simulating Cairo Metro operational events using Python, Azure Event Hubs, Azure Synapse Analytics, Apache Spark, Azure Data Lake Storage Gen2, and Power BI.

## Architecture
- Batch Analytics: Python Simulator → PySpark → ADLS Gen2
- Micro-Batch Ingestion: Python Producer → Azure Event Hubs → Synapse Consumer → ADLS Gen2
- Reporting: Analytical Parquet Files → Power BI

## Main Features
- Passenger Flow Analysis
- Equipment Failure Monitoring
- Station Health Score V3
- Network Health Score
- Congestion Classification
- Operational Alerts
- Executive and Real-Time Operations Dashboards

## Technologies
Python, PySpark, Azure Event Hubs, Azure Synapse Analytics, Azure Data Lake Storage Gen2, Azure Key Vault, Power BI, Parquet.

## Verified Results
- 1,000 simulated metro events processed in Spark.
- 600 events received and saved in a micro-batch test.
- 108 alerts in the documented dashboard dataset.
- Network Health Score: 88.36%.
- End-to-end test: 1 event received, processed, saved, and read back successfully.

## Security
Connection strings and secrets must be provided through environment variables or Azure Key Vault. Never commit credentials.

## Project Scope
This is a simulation-based proof of concept, not a production deployment connected to Cairo Metro.
