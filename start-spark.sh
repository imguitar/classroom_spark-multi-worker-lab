#!/bin/bash
# Simple Spark Launcher for macOS/Linux
# การเปิดใช้งาน Spark แบบง่าย สำหรับ macOS/Linux

# Colors
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

echo -e "${BLUE}🚀 Spark Mathematics Computation Launcher${NC}"
echo -e "${BLUE}การเปิดใช้งาน Spark Mathematics Computation${NC}"
echo

# Check if Docker is running
if ! docker info &> /dev/null; then
    echo -e "${YELLOW}⚠️  Please start Docker Desktop first${NC}"
    echo -e "${YELLOW}⚠️  กรุณาเปิด Docker Desktop ก่อน${NC}"
    exit 1
fi

# Start the cluster
echo -e "${GREEN}🔧 Starting Spark Cluster...${NC}"
echo -e "${GREEN}🔧 กำลังเริ่ม Spark Cluster...${NC}"
docker-compose up -d

# Wait for services
echo -e "${YELLOW}⏳ Waiting for services (15 seconds)...${NC}"
echo -e "${YELLOW}⏳ รอให้บริการเริ่มทำงาน (15 วินาที)...${NC}"
sleep 15

# Show status
echo -e "${GREEN}✅ Services Status:${NC}"
docker-compose ps

echo
echo -e "${GREEN}🌐 Available Services:${NC}"
echo -e "${BLUE}• Spark Master UI: http://localhost:8080${NC}"
echo -e "${BLUE}• Jupyter Lab: http://localhost:8888${NC}"
echo -e "${BLUE}• Spark Application UI: http://localhost:4040 (when running apps)${NC}"

echo
echo -e "${GREEN}🧮 To run mathematics computations:${NC}"
echo -e "${BLUE}docker exec -it spark-master python3 /opt/spark-apps/math_computation.py${NC}"
echo -e "${BLUE}docker exec -it spark-master python3 /opt/spark-apps/distributed_math.py${NC}"

echo
echo -e "${GREEN}🛑 To stop cluster: docker-compose down${NC}"

# Open Spark UI automatically on macOS
if [[ "$OSTYPE" == "darwin"* ]]; then
    echo -e "${GREEN}🔗 Opening Spark Master UI...${NC}"
    open http://localhost:8080
fi
