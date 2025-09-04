PowerShell Quick Start Guide for Spark Mathematics Lab
==================================================

# 1. เริ่มต้น Spark Cluster
docker-compose up --build -d

# 2. รอให้ services เริ่มต้น (30 วินาที)
Start-Sleep -Seconds 30

# 3. ตรวจสอบสถานะ services
docker-compose ps

# 4. รันการทดสอบระบบ
docker exec -it spark-master python3 /opt/spark-apps/system_test.py

# 5. รันการคำนวณพื้นฐาน
docker exec -it spark-master python3 /opt/spark-apps/math_computation.py

# 6. รันอัลกอริธึมกระจาย
docker exec -it spark-master python3 /opt/spark-apps/distributed_math.py

# 7. รันการคำนวณขั้นสูง
docker exec -it spark-master python3 /opt/spark-apps/advanced_math.py

# 8. เปิด Web UIs
# Spark Master UI
Start-Process "http://localhost:8080"

# Jupyter Lab
Start-Process "http://localhost:8888"

# 9. ตรวจสอบ logs
docker logs spark-master
docker logs spark-worker-1

# 10. หยุด services
docker-compose down

# Additional Commands:
# ========================

# เข้าไปใน container
docker exec -it spark-master bash

# รัน PySpark shell
docker exec -it spark-master pyspark --master spark://spark-master:7077

# Submit Spark job
docker exec -it spark-master spark-submit --master spark://spark-master:7077 /opt/spark-apps/math_computation.py

# ตรวจสอบ resource usage
docker stats --no-stream

# ดู network
docker network ls

# Clean up everything
docker-compose down -v
docker system prune -f
