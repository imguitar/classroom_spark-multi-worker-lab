#!/bin/bash
# Spark Mathematics Computation - Docker Launcher for macOS/Linux
# Mathematical Computations with Apache Spark on Docker

set -e  # Exit on error

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
PURPLE='\033[0;35m'
CYAN='\033[0;36m'
NC='\033[0m' # No Color

# Function to print header
print_header() {
    echo -e "${BLUE}===================================================${NC}"
    echo -e "${BLUE}SPARK MATHEMATICS COMPUTATION - DOCKER LAUNCHER${NC}"
    echo -e "${BLUE}Mathematical Computations with Apache Spark on Docker${NC}"
    echo -e "${BLUE}===================================================${NC}"
    echo
}

# Function to print menu
print_menu() {
    echo -e "${CYAN}Select an operation:${NC}"
    echo -e "${GREEN}1.${NC} Build and Start Spark Cluster"
    echo -e "${GREEN}2.${NC} Start Spark Cluster (if already built)"
    echo -e "${GREEN}3.${NC} Run Basic Mathematics Computation"
    echo -e "${GREEN}4.${NC} Run Distributed Mathematics Algorithms"
    echo -e "${GREEN}5.${NC} Run All Mathematics Computations"
    echo -e "${GREEN}6.${NC} Open Jupyter Lab"
    echo -e "${GREEN}7.${NC} View Spark Master Web UI"
    echo -e "${GREEN}8.${NC} Check Services Status"
    echo -e "${GREEN}9.${NC} Stop Spark Cluster"
    echo -e "${GREEN}0.${NC} Exit Program"
    echo
}

# Function to wait for user input
wait_for_user() {
    echo -e "${YELLOW}Press Enter to continue...${NC}"
    read -r
}

# Function to build and start cluster
build_start() {
    echo
    echo -e "${YELLOW}Building and Starting Spark Cluster...${NC}"
    echo -e "${YELLOW}This may take several minutes on first run${NC}"
    
    if ! docker-compose up --build -d; then
        echo -e "${RED}Failed to start cluster${NC}"
        return 1
    fi
    
    echo
    echo -e "${YELLOW}Waiting for services to start (30 seconds)...${NC}"
    sleep 30
    echo -e "${GREEN}Services are ready!${NC}"
    echo
    wait_for_user
}

# Function to start existing cluster
start_cluster() {
    echo
    echo -e "${YELLOW}Starting Spark Cluster...${NC}"
    
    if ! docker-compose up -d; then
        echo -e "${RED}Failed to start cluster${NC}"
        return 1
    fi
    
    echo
    echo -e "${YELLOW}Waiting for services to start (15 seconds)...${NC}"
    sleep 15
    echo -e "${GREEN}Services are ready!${NC}"
    echo
    wait_for_user
}

# Function to run basic math computation
run_basic() {
    echo
    echo -e "${YELLOW}Running Basic Mathematics Computation...${NC}"
    echo -e "${CYAN}Monte Carlo Pi, Matrix Operations, Series, Integration${NC}"
    
    if ! docker exec -it spark-master python3 /opt/spark-apps/math_computation.py; then
        echo -e "${RED}Failed to run basic computation${NC}"
    fi
    
    echo
    wait_for_user
}

# Function to run distributed algorithms
run_distributed() {
    echo
    echo -e "${YELLOW}Running Distributed Mathematics Algorithms...${NC}"
    echo -e "${CYAN}Prime Generation, Factorial, Sequences, Statistics${NC}"
    
    if ! docker exec -it spark-master python3 /opt/spark-apps/distributed_math.py; then
        echo -e "${RED}Failed to run distributed algorithms${NC}"
    fi
    
    echo
    wait_for_user
}

# Function to run all computations
run_all() {
    echo
    echo -e "${YELLOW}Running All Mathematics Computations...${NC}"
    
    if ! docker exec -it spark-master bash /opt/spark-apps/run_all.sh; then
        echo -e "${RED}Failed to run all computations${NC}"
    fi
    
    echo
    wait_for_user
}

# Function to open Jupyter Lab
open_jupyter() {
    echo
    echo -e "${YELLOW}Opening Jupyter Lab...${NC}"
    echo -e "${CYAN}URL: http://localhost:8888${NC}"
    
    # Try to open in browser
    if command -v open &> /dev/null; then
        # macOS
        open http://localhost:8888
    elif command -v xdg-open &> /dev/null; then
        # Linux
        xdg-open http://localhost:8888
    else
        echo -e "${YELLOW}Please open http://localhost:8888 in your browser${NC}"
    fi
    
    wait_for_user
}

# Function to open Spark UI
open_spark_ui() {
    echo
    echo -e "${YELLOW}Opening Spark Master Web UI...${NC}"
    echo -e "${CYAN}URL: http://localhost:8080${NC}"
    
    # Try to open in browser
    if command -v open &> /dev/null; then
        # macOS
        open http://localhost:8080
    elif command -v xdg-open &> /dev/null; then
        # Linux
        xdg-open http://localhost:8080
    else
        echo -e "${YELLOW}Please open http://localhost:8080 in your browser${NC}"
    fi
    
    wait_for_user
}

# Function to check services status
check_status() {
    echo
    echo -e "${YELLOW}Checking Services Status...${NC}"
    docker-compose ps
    echo
    echo -e "${YELLOW}Docker Stats:${NC}"
    docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}"
    echo
    wait_for_user
}

# Function to stop cluster
stop_cluster() {
    echo
    echo -e "${YELLOW}Stopping Spark Cluster...${NC}"
    
    if docker-compose down; then
        echo -e "${GREEN}Services stopped successfully${NC}"
    else
        echo -e "${RED}Failed to stop some services${NC}"
    fi
    
    echo
    wait_for_user
}

# Function to validate Docker is available
check_docker() {
    if ! command -v docker &> /dev/null; then
        echo -e "${RED}Docker is not installed or not in PATH${NC}"
        echo -e "${YELLOW}Please install Docker Desktop for Mac${NC}"
        exit 1
    fi
    
    if ! command -v docker-compose &> /dev/null; then
        echo -e "${RED}Docker Compose is not installed or not in PATH${NC}"
        echo -e "${YELLOW}Please install Docker Compose${NC}"
        exit 1
    fi
    
    if ! docker info &> /dev/null; then
        echo -e "${RED}Docker daemon is not running${NC}"
        echo -e "${YELLOW}Please start Docker Desktop${NC}"
        exit 1
    fi
}

# Main function
main() {
    # Check Docker availability
    check_docker
    
    # Main loop
    while true; do
        clear
        print_header
        print_menu
        
        echo -ne "${CYAN}Please select (0-9): ${NC}"
        read -r choice
        
        case $choice in
            1)
                build_start
                ;;
            2)
                start_cluster
                ;;
            3)
                run_basic
                ;;
            4)
                run_distributed
                ;;
            5)
                run_all
                ;;
            6)
                open_jupyter
                ;;
            7)
                open_spark_ui
                ;;
            8)
                check_status
                ;;
            9)
                stop_cluster
                ;;
            0)
                echo
                echo -e "${GREEN}Thank you for using Spark Mathematics Computation!${NC}"
                echo -e "${BLUE}ขขบคุณที่ใช้ Spark Mathematics Computation!${NC}"
                echo
                exit 0
                ;;
            *)
                echo -e "${RED}Invalid selection. Please choose again.${NC}"
                sleep 2
                ;;
        esac
    done
}

# Run main function
main
