System Architecture and Design
===============================

Overview
--------

The TP Kafka project implements a real-time weather data streaming pipeline using modern big data technologies:

Architecture Diagram

    Real-time Data Sources
            |
            +--- Exercise 1: Simple Producer
            +--- Exercise 3: Weather API Producer (Open-Meteo)
            +--- Exercise 6: Location Producer (Geocoding API)
            |
            v
    Kafka Cluster
            |
            +--- Exercise 2: Consumer Display
            +--- Exercise 4: Spark Stream Processing
            |
            v
    Data Processing
            |
            +--- Exercise 5: Spark Aggregation (Windowing)
            +--- Exercise 7: HDFS Storage
            |
            v
    Storage Layer
            |
            +--- HDFS (Persistent Storage)
            +--- Kafka Topics (Message Queue)

Component Details
------------------

1. Data Producers (Exercises 1, 3, 6)

   Simple Producer (Exercise 1):
   - Sends fixed message to Kafka
   - Purpose: Validate connectivity
   - Target: weather_stream topic

   Weather Producer (Exercise 3):
   - Fetches from Open-Meteo API
   - Real-time weather data (temperature, wind, code)
   - Coordinates: Latitude, Longitude, Timezone
   - Target: weather_stream topic

   Location Producer (Exercise 6):
   - Geocodes city/country to coordinates
   - Uses Open-Meteo Geocoding API
   - Includes location metadata
   - Target: weather_stream topic

2. Message Broker (Kafka)

   Cluster Setup:
   - Kafka broker (wurstmeister/kafka)
   - Zookeeper for coordination
   - Docker network for container communication

   Listeners:
   - PLAINTEXT://localhost:9092 (HOST access)
   - PLAINTEXT_INTERNAL://kafka:9093 (Docker network)

   Topics:
   - weather_stream: Raw data from producers
   - weather_transformed: Processed data with alerts
   - weather_current: Current snapshot

   Partitioning:
   - Single partition for simplicity
   - Can scale to multiple partitions

3. Stream Processing (Spark)

   Exercise 4: Transformation
   - Input: weather_stream
   - Operations:
     * Parse JSON messages
     * Add wind alert levels (0, 1, 2)
     * Add heat alert levels (0, 1, 2)
     * Enrich with processing timestamp
   - Output: weather_transformed topic

   Exercise 5: Aggregation
   - Input: weather_transformed
   - Window: 5-minute sliding, 1-minute slide
   - Aggregations:
     * Count of messages
     * Wind alert counts by level
     * Temperature statistics (avg, min, max)
     * Windspeed statistics (avg, min, max)
   - Output: Console display

4. Consumer & Storage (Exercise 7)

   HDFS Consumer:
   - Input: weather_transformed topic
   - Storage path: /hdfs-data/{country}/{city}/alerts.json
   - Purpose: Persistent storage for analytics
   - Partitioning: By country and city

Data Flow
---------

Message Path

   Producers                Kafka                 Processing                Storage
   
   Producer 1 ----\        /------\               /--------\               /-----\
   Producer 2 ---> Kafka --+------ Spark ---\    /- HDFS   |
   Producer 3 ----/        \------/               \--------/               \-----/
                                    |
                                    +--- Consumer (Display)

Data Formats

All messages use JSON format:

   Weather Stream (producers):
   {
       "latitude": 48.8566,
       "longitude": 2.3522,
       "temperature": 15.2,
       "windspeed": 14.2,
       "weathercode": 3,
       "timestamp": "2026-05-19T13:00",
       "timezone": "Europe/Paris",
       "city": "Paris",        // Optional (Exercise 6)
       "country": "France"     // Optional (Exercise 6)
   }

   Weather Transformed (after Spark):
   {
       "event_time": "2026-05-19T13:00:00Z",
       "latitude": 48.8566,
       "longitude": 2.3522,
       "temperature": 15.2,
       "windspeed": 14.2,
       "wind_alert_level": "level_1",
       "heat_alert_level": "level_0"
   }

   Aggregates (Spark window):
   {
       "window": {
           "start": "2026-05-19T13:00:00Z",
           "end": "2026-05-19T13:05:00Z"
       },
       "count": 42,
       "wind_level_1_count": 5,
       "wind_level_2_count": 2,
       "avg_temperature": 15.4,
       "min_temperature": 12.1,
       "max_temperature": 18.6,
       "avg_windspeed": 13.8,
       "min_windspeed": 8.2,
       "max_windspeed": 22.1
   }

Infrastructure Stack
---------------------

Container Services (docker-compose.yml)

1. Kafka (wurstmeister/kafka)
   - Port: 9092-9093
   - Dual-mode listeners
   - Configurable retention

2. Zookeeper (wurstmeister/zookeeper)
   - Port: 2181
   - Kafka cluster coordination

3. HDFS Namenode (bde2020/hadoop-namenode)
   - Port: 9870, 9000
   - Distributed file system master

4. HDFS Datanode (bde2020/hadoop-datanode)
   - Port: 9864
   - Data storage node

5. Spark Master (bde2020/spark-master)
   - Ports: 8080, 7077
   - Cluster manager

6. Spark Worker (bde2020/spark-worker)
   - Port: 8081
   - Compute node

7. Jupyter Notebook (jupyter/pyspark-notebook)
   - Port: 8888
   - Interactive exploration

8. Resource Manager (bde2020/hadoop-resourcemanager)
   - Port: 8088
   - YARN resource manager

9. Node Manager (bde2020/hadoop-nodemanager)
   - Port: 8042
   - YARN compute

10. History Server (bde2020/hadoop-historyserver)
    - Port: 8188
    - Job history tracking

Scalability Considerations
---------------------------

Current Design:
- Single Kafka broker
- Single Spark executor
- Monolithic data flow

To Scale:

   Multiple Brokers:
   - Add more Kafka instances
   - Configure replicas and partitions
   - Distribute load across brokers

   Spark Cluster:
   - Add more worker nodes
   - Increase executor memory
   - Parallelize partitions

   HDFS:
   - Add more datanodes
   - Configure replication factor
   - Tune block size

Performance Optimization
------------------------

Kafka:
- Batch size: 16KB default
- Compression: snappy or lz4
- Retention: Configure based on storage

Spark:
- Partition count: Match parallelism
- Shuffle partitions: 200 default
- Memory: Configure executor heap

HDFS:
- Block size: 128MB default
- Replication factor: 3 for production
- Buffer size: Tune based on I/O

Fault Tolerance
----------------

Kafka:
- Replication for data durability
- Consumer group for fault-tolerant reading
- Auto-offset management

Spark:
- Checkpoint directories for stateful operations
- Exactly-once semantics with idempotent producers
- Write-ahead logs for recovery

HDFS:
- Replication (default 3)
- Namenode HA (not configured)
- Datanode heartbeat monitoring

Security (Future Enhancements)
------------------------------

Recommended Additions:
- SASL/SCRAM authentication for Kafka
- SSL/TLS encryption for wire protocol
- Kerberos for cluster authentication
- Network policies and firewalls
- Audit logging and monitoring

Integration Points
-------------------

External APIs:
- Open-Meteo Weather API
- Open-Meteo Geocoding API
- No authentication required (free tier)

Monitoring:
- Kafka: Metrics on broker, topics, consumers
- Spark: UI at port 8080
- HDFS: NameNode UI at port 9870
- Yarn: ResourceManager UI at port 8088

Deployment Considerations
--------------------------

Development (Current):
- Single-node Docker Compose setup
- Suitable for learning and testing
- All services on local machine

Production:
- Multi-node cluster
- Managed Kafka (AWS MSK, Confluent Cloud)
- Cloud HDFS (AWS S3, Azure Blob)
- Kubernetes orchestration
- Monitoring and alerting (Prometheus, Grafana)

Documentation References
--------------------------

Docker Compose: See docker-compose.yml
Environment: See hadoop.env
Network: Docker bridge network (kafka_default)
