# Spark Mathematics Computation - macOS Setup Guide
## คู่มือการติดตั้งและใช้งาน Spark Mathematics Computation บน macOS

### 🚀 Quick Start / เริ่มใช้งานแบบเร็ว

```bash
# เริ่ม Spark cluster แบบง่าย
./start-spark.sh

# หรือใช้ launcher แบบโต้ตอบ
./spark-launcher.sh
```

### 📋 Prerequisites / ข้อกำหนดเบื้องต้น

1. **Docker Desktop for Mac** ติดตั้งและเปิดใช้งาน
   ```bash
   # ตรวจสอบการติดตั้ง Docker
   docker --version
   docker-compose --version
   ```

2. **Terminal** (Terminal.app หรือ iTerm2)

### 🛠️ Installation / การติดตั้ง

1. **Clone หรือ Download โปรเจค**
   ```bash
   cd /path/to/your/workspace
   # ถ้า clone จาก Git
   git clone <repository-url>
   cd spark-data-lab
   ```

2. **ให้สิทธิ์ไฟล์ launcher**
   ```bash
   chmod +x spark-launcher.sh
   chmod +x start-spark.sh
   ```

### 🎮 Usage / การใช้งาน

#### วิธีที่ 1: Quick Start Script
```bash
./start-spark.sh
```
สคริปต์นี้จะ:
- เริ่ม Spark cluster อัตโนมัติ
- แสดงสถานะของ services
- เปิด Spark Master UI ใน browser
- แสดงคำสั่งสำหรับรันแอปพลิเคชัน

#### วิธีที่ 2: Interactive Launcher
```bash
./spark-launcher.sh
```
เมนูโต้ตอบที่ให้เลือก:
1. **Build and Start Spark Cluster** - สร้างและเริ่ม cluster
2. **Start Spark Cluster** - เริ่ม cluster ที่สร้างแล้ว
3. **Run Basic Mathematics** - รันการคำนวณพื้นฐาน
4. **Run Distributed Algorithms** - รันอัลกอริธึมแบบกระจาย
5. **Run All Computations** - รันทุกการคำนวณ
6. **Open Jupyter Lab** - เปิด Jupyter Lab
7. **View Spark Master UI** - เปิด Spark Web UI
8. **Check Services Status** - ตรวจสอบสถานะ
9. **Stop Spark Cluster** - หยุด cluster
0. **Exit** - ออกจากโปรแกรม

### 🌐 Web Interfaces / หน้าเว็บต่างๆ

- **Spark Master UI**: http://localhost:8080
  - ดูข้อมูล cluster, workers, และ applications
- **Jupyter Lab**: http://localhost:8888  
  - รันโน๊ตบุ๊ค Python/Spark แบบ interactive
- **Spark Application UI**: http://localhost:4040
  - ดูรายละเอียดของแอปพลิเคชันที่กำลังทำงาน

### 🧮 Running Applications / การรันแอปพลิเคชัน

#### การคำนวณพื้นฐาน (Basic Mathematics)
```bash
docker exec -it spark-master python3 /opt/spark-apps/math_computation.py
```
รวม: Monte Carlo Pi Estimation, Matrix Operations, Mathematical Series, Numerical Integration

#### อัลกอริธึมแบบกระจาย (Distributed Algorithms)
```bash
docker exec -it spark-master python3 /opt/spark-apps/distributed_math.py
```
รวม: Prime Number Generation, Factorial Computation, Mathematical Sequences, Statistics

#### รันทุกแอปพลิเคชัน
```bash
docker exec -it spark-master bash /opt/spark-apps/run_all.sh
```

### 🐳 Docker Commands / คำสั่ง Docker

```bash
# เริ่ม cluster
docker-compose up -d

# ดูสถานะ
docker-compose ps

# ดู logs
docker-compose logs spark-master

# เข้าไปใน container
docker exec -it spark-master bash

# หยุด cluster
docker-compose down

# สร้างใหม่และเริ่ม
docker-compose up --build -d
```

### 📁 Project Structure / โครงสร้างโปรเจค

```
spark-data-lab/
├── docker-compose.yml          # Docker Compose configuration
├── Dockerfile                  # Official Apache Spark image
├── spark-launcher.sh          # macOS/Linux launcher (ใหม่)
├── start-spark.sh             # Quick start script (ใหม่)
├── spark-launcher.bat         # Windows launcher (เก่า)
├── apps/                      # Python applications
│   ├── math_computation.py    # การคำนวณพื้นฐาน
│   ├── distributed_math.py    # อัลกอริธึมแบบกระจาย
│   ├── advanced_math.py       # การคำนวณขั้นสูง
│   └── run_all.sh            # รันทุกแอป
├── notebooks/                 # Jupyter notebooks
│   └── spark_mathematics_demo.ipynb
├── data/                      # Data directory
└── requirements.txt           # Python dependencies
```

### 🔧 Troubleshooting / แก้ปัญหา

#### ปัญหา: Docker ไม่ทำงาน
```bash
# ตรวจสอบ Docker Desktop ทำงานหรือไม่
docker info

# ถ้าไม่ทำงาน ให้เปิด Docker Desktop app
```

#### ปัญหา: Port ถูกใช้งานแล้ว
```bash
# ตรวจสอบ port ที่ใช้งาน
lsof -i :8080
lsof -i :8888

# หยุด process ที่ใช้ port
sudo kill -9 <PID>
```

#### ปัญหา: Permission denied
```bash
# ให้สิทธิ์ไฟล์
chmod +x spark-launcher.sh
chmod +x start-spark.sh
```

#### ปัญหา: Container ไม่เริ่มทำงาน
```bash
# ดู logs เพื่อหาสาเหตุ
docker-compose logs

# สร้างใหม่
docker-compose down
docker-compose up --build -d
```

### ⚡ Performance Tips / เคล็ดลับเพื่อประสิทธิภาพ

1. **ปรับ Memory**: แก้ไข `docker-compose.yml`
   ```yaml
   environment:
     - SPARK_WORKER_MEMORY=4g  # เพิ่มจาก 2g
   ```

2. **ปรับ CPU Cores**:
   ```yaml
   environment:
     - SPARK_WORKER_CORES=4  # เพิ่มจาก 2
   ```

3. **Docker Desktop Settings**:
   - เพิ่ม Memory allocation ใน Docker Desktop preferences
   - เพิ่มจำนวน CPUs

### 📞 Support / การสนับสนุน

หากมีปัญหาการใช้งาน:
1. ตรวจสอบ Docker Desktop ทำงานปกติ
2. ดู logs: `docker-compose logs`
3. รีสตาร์ท cluster: `docker-compose down && docker-compose up -d`
4. สร้างใหม่: `docker-compose up --build -d`

---

## 🎉 Enjoy your Spark Mathematics Computations!
## 🎉 สนุกกับการคำนวณทางคณิตศาสตร์ด้วย Spark!
