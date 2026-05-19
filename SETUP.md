Setup and Installation Guide
=============================

Prerequisites
-------------

Before starting, ensure you have the following installed:

1. Docker Desktop (or Docker + Docker Compose)
2. Python 3.7 or higher
3. Git
4. Internet connection (for API calls)

Windows Users: Ensure Docker Desktop is running

Installation Steps
-------------------

1. Clone the Repository

   git clone https://github.com/Mohamed-Amine0/TP_Kafka.git
   cd TP_Kafka

2. Install Python Dependencies

   pip install -r requirements.txt

   This installs:
   - kafka-python: Kafka client library
   - requests: HTTP library for API calls
   - pyspark: Spark Python bindings (optional, for local testing)

3. Start Docker Infrastructure

   docker compose up -d

   This starts all 11 services:
   - Kafka broker with Zookeeper
   - HDFS cluster (Namenode + Datanode)
   - Spark cluster (Master + Worker)
   - Jupyter Notebook for exploration
   - Yarn Resource Manager and Node Manager
   - Spark History Server

4. Verify Services

   docker compose ps

   All services should show "Up" status. Wait 30-60 seconds after startup.

5. Verify Kafka Connectivity

   docker exec kafka kafka-topics.sh --list --bootstrap-server localhost:9092

   Expected output:
   - __consumer_offsets
   - weather_stream (if exercises were run)
   - weather_transformed (if exercises were run)

6. (Optional) Access Jupyter Notebook

   Open browser to: http://localhost:8888
   No password required
   Mount point: /home/jovyan/work

Configuration
--------------

Docker Compose Network

Services communicate via Docker network (kafka_default):
- HOST machine: Use localhost:9092 for Kafka
- Docker containers: Use kafka:9092 for Kafka
- HDFS Namenode: namenode:9000 (internal) or localhost:9000 (external)
- Spark Master: spark-master:7077 (internal) or localhost:8080 (UI)

Environment Variables

See docker-compose.yml:
- KAFKA_LISTENERS: Configure Kafka listener ports
- KAFKA_ADVERTISED_LISTENERS: Advertise addresses to clients
- HADOOP_* variables: Hadoop configuration

Python Environment Setup

1. Create virtual environment (recommended):

   python -m venv venv
   source venv/bin/activate  # Linux/Mac
   venv\Scripts\activate     # Windows

2. Install requirements:

   pip install -r requirements.txt

3. Set Python path (optional):

   export PYTHONPATH=$(pwd):$PYTHONPATH

Testing the Setup
------------------

Test 1: Simple Producer

   cd exercises/01_producer_simple
   python main.py

   Expected: Message sent successfully with offset

Test 2: Simple Consumer (in another terminal)

   cd exercises/02_consumer
   python main.py weather_stream

   Expected: Receives the message from Test 1

Test 3: Weather API Producer

   cd exercises/03_producer_weather
   python main.py 48.8566 2.3522 5 3

   Expected: 3 messages with real weather data

Troubleshooting
----------------

Issue: "NoBrokersAvailable" error

   Solution: Wait 30-60 seconds after docker compose up -d
   Kafka needs time to initialize

Issue: "Connection refused"

   Solution: Verify docker compose is running
   docker compose ps
   If services are stopped, restart them

Issue: Python module not found

   Solution: Install requirements
   pip install -r requirements.txt

Issue: Docker containers not starting

   Solution: Check Docker daemon status
   docker ps
   If failed, restart Docker Desktop

Issue: Kafka topics not created

   Solution: Topics are auto-created when first used
   Run Exercise 1 to create weather_stream topic

Stopping Services
------------------

To stop all services:

   docker compose down

To stop without removing volumes:

   docker compose stop

To remove all data:

   docker compose down -v

Restarting Services

   docker compose restart

Checking Logs
--------------

View all logs:

   docker compose logs

View specific service logs:

   docker logs kafka
   docker logs namenode
   docker logs spark-master

Follow logs in real-time:

   docker compose logs -f kafka

Performance Considerations
---------------------------

Memory Requirements:
- Docker Desktop minimum: 4GB
- Recommended: 8GB or more
- Per service allocations in docker-compose.yml

Network Performance:
- Use wired connection for better performance
- Wireless can introduce latency

Disk Space:
- Docker images: ~5GB
- Running containers: ~500MB
- HDFS data: depends on usage

Next Steps
----------

1. Complete Exercise 1-7 in order
2. Review ARCHITECTURE.md for system design
3. Check TESTING.md for validation results
4. Explore API_USAGE.md for API details

Support
-------

For issues:
1. Check logs: docker logs service_name
2. Verify connectivity: docker compose ps
3. Review README.md for quick reference
