@echo off
echo ===================================================
echo SPARK MATHEMATICS COMPUTATION - DOCKER LAUNCHER
echo Mathematical Computations with Apache Spark on Docker
echo ===================================================
echo.

:menu
echo Select an operation:
echo 1. Build and Start Spark Cluster
echo 2. Start Spark Cluster (if already built)
echo 3. Run Basic Mathematics Computation
echo 4. Run Distributed Mathematics Algorithms
echo 5. Run All Mathematics Computations
echo 6. Open Jupyter Lab
echo 7. View Spark Master Web UI
echo 8. Check Services Status
echo 9. Stop Spark Cluster
echo 0. Exit Program
echo.

set /p choice="Please select (0-9): "

if "%choice%"=="1" goto build_start
if "%choice%"=="2" goto start
if "%choice%"=="3" goto run_basic
if "%choice%"=="4" goto run_distributed  
if "%choice%"=="5" goto run_all
if "%choice%"=="6" goto jupyter
if "%choice%"=="7" goto spark_ui
if "%choice%"=="8" goto check_status
if "%choice%"=="9" goto stop
if "%choice%"=="0" goto exit

echo Invalid selection. Please choose again.
goto menu

:build_start
echo.
echo Building and Starting Spark Cluster...
echo This may take several minutes on first run
docker-compose up --build -d
echo.
echo Waiting for services to start (30 seconds)...
timeout /t 30 /nobreak
echo Services are ready!
echo.
pause
goto menu

:start
echo.
echo Starting Spark Cluster...
docker-compose up -d
echo.
echo Waiting for services to start (15 seconds)...
timeout /t 15 /nobreak
echo Services are ready!
echo.
pause
goto menu

:run_basic
echo.
echo Running Basic Mathematics Computation...
echo Monte Carlo Pi, Matrix Operations, Series, Integration
docker exec -it spark-master python3 /opt/spark-apps/math_computation.py
echo.
pause
goto menu

:run_distributed
echo.
echo Running Distributed Mathematics Algorithms...
echo Prime Generation, Factorial, Sequences, Statistics
docker exec -it spark-master python3 /opt/spark-apps/distributed_math.py
echo.
pause
goto menu

:run_all
echo.
echo Running All Mathematics Computations...
docker exec -it spark-master bash /opt/spark-apps/run_all.sh
echo.
pause
goto menu

:jupyter
echo.
echo Opening Jupyter Lab...
echo URL: http://localhost:8888
start http://localhost:8888
pause
goto menu

:spark_ui
echo.
echo Opening Spark Master Web UI...
echo URL: http://localhost:8080
start http://localhost:8080
pause
goto menu

:check_status
echo.
echo Checking Services Status...
docker-compose ps
echo.
echo Docker Stats:
docker stats --no-stream --format "table {{.Container}}\t{{.CPUPerc}}\t{{.MemUsage}}\t{{.NetIO}}"
echo.
pause
goto menu

:stop
echo.
echo Stopping Spark Cluster...
docker-compose down
echo Services stopped successfully
echo.
pause
goto menu

:exit
echo.
echo Thank you for using Spark Mathematics Computation!
echo.
pause
exit /b 0
