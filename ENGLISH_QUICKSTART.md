# Apache Spark Mathematics Lab - English Version

## 🎯 **Project Overview**

This is a complete Apache Spark 3.5 project for mathematical computations on Docker with 1 Master node and 3 Worker nodes, fully translated to English.

## 🚀 **Quick Start**

### Option 1: Windows Launcher (Recommended)
```cmd
spark-launcher.bat
```

### Option 2: Manual Docker Commands
```powershell
# Start the cluster
docker-compose up --build -d

# Wait for services (30 seconds)
timeout 30

# Check status
docker-compose ps

# Run basic computations
docker exec -it spark-master python3 /opt/spark-apps/math_computation.py

# Run distributed algorithms
docker exec -it spark-master python3 /opt/spark-apps/distributed_math.py

# Run advanced computations
docker exec -it spark-master python3 /opt/spark-apps/advanced_math.py

# Run system tests
docker exec -it spark-master python3 /opt/spark-apps/system_test.py
```

### Option 3: Jupyter Lab
1. Start cluster: `docker-compose up -d`
2. Open: http://localhost:8888
3. Open notebook: `spark_mathematics_demo.ipynb`

## 📊 **Web Interfaces**

- **Spark Master UI**: http://localhost:8080
- **Worker 1 UI**: http://localhost:8081  
- **Worker 2 UI**: http://localhost:8082
- **Worker 3 UI**: http://localhost:8083
- **Jupyter Lab**: http://localhost:8888
- **Application UI**: http://localhost:4040 (when jobs are running)

## 🧮 **Mathematical Computations Available**

### 1. **Basic Mathematics** (`math_computation.py`)
- Monte Carlo Pi estimation
- Distributed matrix operations
- Mathematical series computations
- Numerical integration

### 2. **Distributed Algorithms** (`distributed_math.py`)
- Prime number generation
- Large factorial calculations
- Mathematical sequences (Fibonacci, Catalan, etc.)
- Statistical computations

### 3. **Advanced Mathematics** (`advanced_math.py`)
- Mandelbrot set (fractal computation)
- Differential equations solver
- Fourier transform analysis
- Particle swarm optimization

### 4. **System Testing** (`system_test.py`)
- Cluster connectivity tests
- Performance benchmarking
- Scalability analysis
- Error handling validation

## 📁 **Project Structure**
```
Spark-Lab/
├── spark-launcher.bat              # Windows GUI launcher
├── docker-compose.yml              # Docker services definition
├── Dockerfile                      # Spark 3.5 container
├── spark-defaults.conf             # Spark configuration
├── requirements.txt                # Python dependencies
├── README.md                       # Main documentation
├── POWERSHELL_GUIDE.md            # PowerShell commands
├── apps/                          # Python applications
│   ├── math_computation.py        # Basic computations
│   ├── distributed_math.py        # Distributed algorithms
│   ├── advanced_math.py           # Advanced mathematics
│   ├── system_test.py             # System testing
│   └── run_all.sh                 # Run all scripts
├── notebooks/                     # Jupyter environment
│   └── spark_mathematics_demo.ipynb
└── data/                         # Data directory
```

## 🔧 **Configuration Options**

### Resource Scaling
Edit `docker-compose.yml`:
```yaml
environment:
  - SPARK_WORKER_CORES=4        # CPU cores per worker
  - SPARK_WORKER_MEMORY=4g      # Memory per worker
```

### Adding More Workers
Add to `docker-compose.yml`:
```yaml
spark-worker-4:
  build: .
  container_name: spark-worker-4
  ports:
    - "8084:8081"
  # ... same config as other workers
```

## 📈 **Sample Output**

```
SPARK MATHEMATICS COMPUTATION
Mathematical Computations with Apache Spark
============================================================
Spark Version: 3.5.0
Available Executors: 3
============================================================

Computing Pi with Monte Carlo (5,000,000 samples)
Number of partitions: 12
Calculated Pi value: 3.141836
Actual Pi value: 3.141593
Error: 0.000243
Execution time: 2.45 seconds
--------------------------------------------------

Distributed Prime Generation (1 to 50,000)
Primes found: 5,133
First 10 primes: [2, 3, 5, 7, 11, 13, 17, 19, 23, 29]
Execution time: 3.21 seconds
--------------------------------------------------
```

## 🛠️ **Troubleshooting**

### Common Issues:
1. **Port conflicts**: Change ports in docker-compose.yml
2. **Memory issues**: Increase SPARK_WORKER_MEMORY
3. **Slow performance**: Increase partitions or worker resources
4. **Connection issues**: Ensure Docker is running and ports are available

### Debug Commands:
```bash
# Check logs
docker logs spark-master
docker logs spark-worker-1

# Check resources
docker stats

# Enter container
docker exec -it spark-master bash

# Test connectivity
docker network inspect spark-lab_spark-network
```

## 🎓 **Learning Outcomes**

This project demonstrates:
- ✅ Distributed computing with Apache Spark
- ✅ Docker containerization and orchestration  
- ✅ Parallel mathematical algorithms
- ✅ Performance monitoring and optimization
- ✅ Data partitioning strategies
- ✅ Fault tolerance and error handling

## 🔄 **Clean Up**

Stop and remove everything:
```bash
docker-compose down -v
docker system prune -f
```

---

**🚀 Ready to explore distributed mathematical computing with Apache Spark!**

For detailed technical documentation, see `README.md`.  
For PowerShell commands, see `POWERSHELL_GUIDE.md`.

*Last updated: September 2025 | Apache Spark 3.5.0 | Python 3.x*
