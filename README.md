# Framework-project 

##Project Title : 
-
ETL Pipeline with Apache Hive : raw data ingestion, SQL transformations and optimized table creation

##Short Description:
-
This project demonstrates the implementation of a batch ETL (Extract, Transform, Load) pipeline using Apache Hive. Raw CSV data is ingested into HDFS, transformed using HiveQL and stored in optimized columnar tables (ORC format).

##Chosen Tool:
-
Apache Hive

##Why We Selected This Tool:
-
Apache Hive was selected because:
- it enables querying large volumes of data stored in HDFS using SQL
- it is a core component of the Hadoop ecosystem
- it is widely used for batch ETL pipelines and data warehousing
- it allows demonstration of key Big Data concepts: distributed storage, optimized formats (ORC/Parquet), separation of storage and computation

##Installation Steps:
-
The environment was deployed locally using Docker and Docker Compose.
1. Install Docker and Docker Compose
2. Start Hadoop (NameNode, DataNode) and Hive services (Metastore, HiveServer2)
3. Verify that all services are running correctly via:
-HDFS web interface (NameNode UI)
-Docker container logs   
4. Connect to Hive using Beeline

##A Mininal Working Example:
-

## Screenshots


Add project README
