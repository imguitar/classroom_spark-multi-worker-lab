#!/bin/bash

echo "=================================================="
echo "SPARK MATHEMATICS COMPUTATION LAUNCHER"
echo "Mathematical Computations with Apache Spark"
echo "=================================================="

echo "Starting computations..."
echo ""

# Run basic mathematics computation
echo "1. Basic Mathematics Computation"
echo "   Monte Carlo Pi, Matrix Operations, Series, Integration"
python3 /opt/spark-apps/math_computation.py

echo ""
echo "=================================================="
echo ""

# Run distributed mathematics algorithms  
echo "2. Distributed Mathematics Algorithms"
echo "   Prime Generation, Factorial, Sequences, Statistics"
python3 /opt/spark-apps/distributed_math.py

echo ""
echo "=================================================="
echo "All computations completed successfully!"
echo "=================================================="
