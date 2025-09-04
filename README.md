# Apache Spark Mathematics Computation Project
## Mathematical Computations with Apache Spark 3.5 on Docker

This project demonstrates the use of Apache Spark 3.5 on Docker Compose for distributed mathematical computations with 1 Master node and 3 Worker nodes

## 🏗️ Project Structure

```
Spark-Lab/
├── docker-compose.yml          # Docker Compose configuration
├── Dockerfile                  # Spark container image
├── apps/                       # Python applications
│   ├── math_computation.py     # Basic computations
│   ├── distributed_math.py     # Distributed algorithms
│   └── run_all.sh             # Run all scripts
├── notebooks/                  # Jupyter notebooks
│   └── spark_mathematics_demo.ipynb
├── data/                       # Data directory (for future use)
└── README.md                   # This file
```

## 🐳 Docker Configuration

**Updated to use Official Apache Spark Docker Image**

This project now uses the official `apache/spark:3.5.0-scala2.12-java11-python3-ubuntu` base image instead of building Spark from scratch. This provides:

- ✅ **Faster builds**: No need to download and install Spark manually
- ✅ **Official support**: Uses Apache's maintained image
- ✅ **Better stability**: Pre-tested and optimized configuration
- ✅ **Security updates**: Regular updates from Apache team
- ✅ **Smaller image size**: Optimized layers and dependencies

### Docker Compose Services

- **spark-master**: Spark Master node (port 8080)
- **spark-worker-1**: Worker node 1 (port 8081)
- **spark-worker-2**: Worker node 2 (port 8082)  
- **spark-worker-3**: Worker node 3 (port 8083)
- **jupyter**: Jupyter Lab server (port 8888)

## 📊 Supported Mathematical Computations

### 1. Basic Mathematics (`math_computation.py`)
- **Monte Carlo Pi Estimation**: Estimate π using Monte Carlo method
- **Matrix Operations**: Distributed matrix computations (statistics, norms)
- **Mathematical Series**: Harmonic series, square series, Fibonacci
- **Numerical Integration**: Definite integral computation

### 2. Distributed Algorithms (`distributed_math.py`)
- **Prime Number Generation**: Distributed prime number finding
- **Factorial Computation**: Large factorial calculations
- **Mathematical Sequences**: Fibonacci, Catalan numbers, Triangular numbers
- **Statistical Computations**: Distributed statistical calculations

## 🚀 Installation and Usage Guide

### Step 1: Prepare Environment
```bash
# Clone or download the project
cd Spark-Lab

# Build and start services
docker-compose up --build
```

### Step 2: Wait for Services to be Ready
Wait for all services to start (approximately 2-3 minutes) then visit:

- **Spark Master UI**: http://localhost:8080
- **Jupyter Lab**: http://localhost:8888
- **Spark Application UI**: http://localhost:4040 (when applications are running)

### Step 3: Run Computations

#### Method 1: Run via Terminal
```bash
# Run basic mathematics
docker exec -it spark-master python3 /opt/spark-apps/math_computation.py

# Run distributed algorithms  
docker exec -it spark-master python3 /opt/spark-apps/distributed_math.py

# Or run all
docker exec -it spark-master bash /opt/spark-apps/run_all.sh
```

#### Method 2: Use Launcher Scripts (macOS/Linux)
```bash
# Quick start
./start-spark.sh

# Interactive menu
./spark-launcher.sh
```

#### Method 3: Use Jupyter Lab
1. Open http://localhost:8888
2. Open file `notebooks/spark_mathematics_demo.ipynb`
3. Run cells one by one to see results

#### Method 4: Submit job via spark-submit
```bash
docker exec -it spark-master spark-submit \
    --master spark://spark-master:7077 \
    --executor-cores 2 \
    --executor-memory 1g \
    /opt/spark-apps/math_computation.py
```

### For macOS Users / สำหรับผู้ใช้ macOS

We've created special launcher scripts for macOS:
- `spark-launcher.sh` - Interactive menu launcher
- `start-spark.sh` - Quick start script  
- `MACOS_GUIDE.md` - Complete macOS setup guide

เราได้สร้างสคริปต์พิเศษสำหรับ macOS:
- `spark-launcher.sh` - เมนูโต้ตอบ
- `start-spark.sh` - สคริปต์เริ่มใช้งานเร็ว
- `MACOS_GUIDE.md` - คู่มือการติดตั้งแบบสมบูรณ์สำหรับ macOS

## 📈 Sample Results

### Monte Carlo Pi Estimation
```
Computing Pi with Monte Carlo (5,000,000 samples)
Number of partitions: 12
Calculated Pi value: 3.141836
Actual Pi value: 3.141593
Error: 0.000243
Execution time: 2.45 seconds
```

### Prime Number Generation
```
Distributed Prime Generation (1 to 50,000)
Primes found: 5,133
First 10 primes: [2, 3, 5, 7, 11, 13, 17, 19, 23, 29]
Last 10 primes: [49943, 49957, 49991, 49993, 49999]
Execution time: 3.21 seconds
```

## 🔧 Configuration

### Resource Tuning
Edit `docker-compose.yml`:
```yaml
environment:
  - SPARK_WORKER_CORES=4      # Increase CPU cores
  - SPARK_WORKER_MEMORY=4g    # Increase memory
```

### Adding Workers
Add new service in `docker-compose.yml`:
```yaml
spark-worker-4:
  build: .
  container_name: spark-worker-4
  # ... configuration similar to other workers
```

## 📊 Performance Monitoring

### Spark Web UIs
- **Master UI** (http://localhost:8080): View cluster and worker status
- **Worker UIs** (http://localhost:8081-8083): View individual worker status
- **Application UI** (http://localhost:4040): View job execution details

### Monitoring Commands
```bash
# View master logs
docker logs spark-master

# View worker logs
docker logs spark-worker-1

# Check resource usage
docker stats
```

## 🧮 Adding New Computations

### Add New Functions
1. Edit files in `apps/` folder
2. Add new functions following existing patterns
3. Rebuild container: `docker-compose up --build`

### Example Custom Function
```python
def my_custom_computation(spark, n=1000000):
    \"\"\"
    Custom computation
    \"\"\"
    data = spark.sparkContext.parallelize(range(1, n+1), numSlices=12)
    result = data.map(lambda x: your_function(x)).reduce(lambda a, b: a + b)
    return result
```

## 🐛 Troubleshooting

### Common Issues

1. **Workers not connecting to Master**
   - Check network connectivity
   - Wait for master to start first (sleep 10 seconds)

2. **Out of Memory Error**
   - Increase `SPARK_WORKER_MEMORY`
   - Reduce workload size or increase partitions

3. **Slow Performance**
   - Increase number of partitions
   - Check CPU and memory usage

4. **Port Conflicts**
   - Change port mapping in docker-compose.yml
   - Check used ports: `netstat -an`

### Debugging
```bash
# Enter container
docker exec -it spark-master bash

# Check Spark configuration
cat $SPARK_HOME/conf/spark-defaults.conf

# Test connectivity
telnet spark-worker-1 8081
```

## 📝 Additional Notes

- This project is suitable for learning and experimenting with Spark
- For production use, consider using actual Hadoop cluster
- Mathematical computations are examples, can be adapted for other data science applications
- Memory and CPU requirements depend on workload size

## 🎯 Future Development

- Add ML algorithms support
- Add monitoring with Prometheus/Grafana  
- Add connections to external data sources
- Develop web dashboard for results visualization

---

**Created by**: GitHub Copilot  
**Version**: Apache Spark 3.5.0  
**Language**: Python 3.x
