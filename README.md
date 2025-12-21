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
Step 1: Clone the Repository
bashgit clone https://github.com/cycy856/Framework-project/hive-etl-pipeline.git
cd hive-etl-pipeline
Step 2: Start the Hadoop + Hive Cluster
bashdocker-compose up -d
This will start:

NameNode: HDFS metadata manager
DataNode: HDFS data storage
PostgreSQL: Hive Metastore database
Hive Metastore: Metadata service
HiveServer2: SQL query interface

Step 3: Verify All Services Are Running
bashdocker ps
You should see 5 containers running:

namenode
datanode
hive-metastore-postgresql
hive-metastore
hive-server

Step 4: Initialize Hive Metastore Schema (First Time Only)
bashdocker run --rm -it --network hive-etl-pipeline_hive \
  --env-file hadoop.env \
  bde2020/hive:2.3.2-postgresql-metastore \
  /opt/hive/bin/schematool -initSchema -dbType postgres
Step 5: Access Hive via Beeline
bashdocker exec -it hive-server beeline -u jdbc:hive2://localhost:10000

Minimal Working Example
Load Sample Data into HDFS
bash# Copy CSV file to NameNode container
docker cp data/sample/liste_biens_complets.csv namenode:/tmp/

# Create directory in HDFS
docker exec -it namenode hdfs dfs -mkdir -p /user/hive/warehouse/raw_data

# Upload CSV to HDFS
docker exec -it namenode hdfs dfs -put /tmp/liste_biens_complets.csv /user/hive/warehouse/raw_data/
Execute ETL Pipeline in Beeline
sql-- Connect to Beeline first
-- docker exec -it hive-server beeline -u jdbc:hive2://localhost:10000

-- 1. EXTRACT: Create external table on raw CSV data
CREATE DATABASE IF NOT EXISTS immobilier_etl;
USE immobilier_etl;

CREATE EXTERNAL TABLE raw_biens (
    valeur_fonciere DOUBLE,
    adresse_numero DOUBLE,
    adresse_nom_voie STRING,
    code_postal DOUBLE,
    nom_commune STRING,
    code_commune INT,
    numero_du_bien DOUBLE,
    surface_du_bien DOUBLE,
    population INT,
    hypermarche INT,
    supermarche INT,
    superette INT,
    epicerie INT,
    nom_ZdA STRING,
    mode STRING,
    distance_bien_transport_km DOUBLE
)
ROW FORMAT DELIMITED
FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/user/hive/warehouse/raw_data/'
TBLPROPERTIES ("skip.header.line.count"="1");

-- Verify data loaded
SELECT * FROM raw_biens LIMIT 5;

-- 2. TRANSFORM: Enrich data with calculated columns
CREATE TABLE enriched_biens AS
SELECT 
    *,
    ROUND(valeur_fonciere / surface_du_bien, 2) AS prix_m2,
    CASE 
        WHEN valeur_fonciere < 200000 THEN 'Économique'
        WHEN valeur_fonciere < 300000 THEN 'Moyen'
        WHEN valeur_fonciere < 500000 THEN 'Élevé'
        ELSE 'Premium'
    END AS categorie_prix,
    (hypermarche + supermarche + superette + epicerie) AS total_commerces
FROM raw_biens
WHERE surface_du_bien > 0;

-- 3. LOAD: Create optimized ORC table
CREATE TABLE enriched_biens_orc
STORED AS ORC
TBLPROPERTIES ("orc.compress"="SNAPPY")
AS SELECT * FROM enriched_biens;

-- 4. ANALYZE: Aggregate statistics by city
CREATE TABLE stats_par_commune AS
SELECT 
    nom_commune,
    COUNT(*) AS nombre_biens,
    ROUND(AVG(valeur_fonciere), 2) AS prix_moyen,
    ROUND(AVG(prix_m2), 2) AS prix_m2_moyen
FROM enriched_biens
GROUP BY nom_commune
ORDER BY nombre_biens DESC;

-- View results
SELECT * FROM stats_par_commune LIMIT 10;

 Execution Proof
Screenshots

Docker Containers Running and shows all 5 containers (namenode, datanode, hive-metastore, hive-server, postgresql) in healthy state
<img width="1886" height="231" alt="image" src="https://github.com/user-attachments/assets/693edcf9-2fdf-4b25-943a-2241230bc279" />

Beeline Connection (screenshots/02_hive_connection.png)
<img width="1776" height="201" alt="image" src="https://github.com/user-attachments/assets/a3941f6a-bbf8-4247-b3bf-068dc436d494" />
Successful connection to HiveServer2 via JDBC

Raw Data Loaded
<img width="1876" height="282" alt="image" src="https://github.com/user-attachments/assets/f8c0e76c-5fa0-466d-9e30-eb0a4d1d4226" />
Query showing first 5 rows from raw_biens table

Transformed Data (

<img width="1788" height="342" alt="image" src="https://github.com/user-attachments/assets/51b7e22d-50e6-4811-84b4-b9b59973aedb" />



<img width="1245" height="166" alt="image" src="https://github.com/user-attachments/assets/05a9bd62-1503-41b2-8d9a-862fb7999801" />

Raw table query: ~2 seconds
ORC optimized query: ~0.5 seconds (4x faster)
Partitioned table query: ~0.2 seconds (10x faster)

My Setup Notes
What I Learned: The Importance of Metastore Initialization
One of the most challenging aspects of setting up Hive was understanding the Metastore architecture. Initially, I assumed that simply starting the containers would be sufficient. However, I encountered persistent errors:
Starting hive metastore on port 9083
0: Opening raw store with implementation class:org.apache.hadoop.hive.metastore.ObjectStore
MetaException(message:Version information not found in metastore.)
Key Learning: The Hive Metastore requires a separate relational database (PostgreSQL in our case) to store metadata about tables, partitions, and schemas. This database must be initialized with the correct schema before Hive can function.
Problem-Solving Process:

Investigation: Examined logs to identify that Hive was trying to use Derby instead of PostgreSQL

bash   docker logs hive-metastore --tail 50
Revealed: Metastore connection URL: jdbc:derby:;databaseName=metastore_db

Configuration Fix: Modified hadoop.env to explicitly configure PostgreSQL connection parameters
Schema Initialization: Used schematool to create necessary tables in PostgreSQL

bash   schematool -initSchema -dbType postgres
Success message:
   Initialization script completed
   schemaTool completed

Verification: Confirmed metastore started successfully:

   Started the new metaserver on port [9083]...
Screenshot Evidence: See screenshots/metastore_init_success.png showing successful initialization.
Understanding ORC File Format Benefits
Another significant learning was the impact of file format on query performance:
Experiment: Same query on different table formats
sql-- Text format (CSV)
SELECT AVG(prix_m2) FROM enriched_biens 
WHERE nom_commune = 'BOULOGNE-BILLANCOURT';
-- Time: 1.953 seconds

-- ORC format
SELECT AVG(prix_m2) FROM enriched_biens_orc 
WHERE nom_commune = 'BOULOGNE-BILLANCOURT';
-- Time: 0.523 seconds

-- ORC + Partitioned
SELECT AVG(prix_m2) FROM enriched_biens_partitioned 
WHERE nom_commune = 'BOULOGNE-BILLANCOURT';
-- Time: 0.179 seconds
Result: 10x performance improvement with proper optimization!
