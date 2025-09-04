"""
Spark Mathematics Computation Examples
Mathematical computations with Apache Spark
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, avg, stddev, min, max, count, col
from pyspark.sql.types import *
import numpy as np
import time

def create_spark_session():
    """Create Spark Session"""
    spark = SparkSession.builder \
        .appName("MathematicsComputation") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def parallel_monte_carlo_pi(spark, num_samples=1000000, num_partitions=12):
    """
    Calculate Pi using Monte Carlo method in parallel
    """
    print(f"Computing Pi with Monte Carlo ({num_samples:,} samples)")
    print(f"Number of partitions: {num_partitions}")
    
    def sample_pi(num_points):
        """Sample random points and count those inside circle"""
        np.random.seed()
        x = np.random.uniform(-1, 1, num_points)
        y = np.random.uniform(-1, 1, num_points)
        inside_circle = (x*x + y*y <= 1).sum()
        return inside_circle
    
    # Divide work into partitions
    points_per_partition = num_samples // num_partitions
    partitions = spark.sparkContext.parallelize(
        [points_per_partition] * num_partitions, 
        numSlices=num_partitions
    )
    
    start_time = time.time()
    
    # Calculate in parallel
    total_inside = partitions.map(sample_pi).reduce(lambda a, b: a + b)
    pi_estimate = 4.0 * total_inside / num_samples
    
    end_time = time.time()
    
    print(f"Calculated Pi value: {pi_estimate:.6f}")
    print(f"Actual Pi value: {np.pi:.6f}")
    print(f"Error: {abs(pi_estimate - np.pi):.6f}")
    print(f"Execution time: {end_time - start_time:.2f} seconds")
    print("-" * 50)
    
    return pi_estimate

def parallel_matrix_operations(spark, matrix_size=1000):
    """
    Parallel matrix operations computation
    """
    print(f"Matrix Operations ({matrix_size} x {matrix_size})")
    
    # Create DataFrame for matrix
    rows = []
    for i in range(matrix_size):
        for j in range(matrix_size):
            rows.append((i, j, float(np.random.randn())))
    
    schema = StructType([
        StructField("row", IntegerType(), True),
        StructField("col", IntegerType(), True),
        StructField("value", DoubleType(), True)
    ])
    
    matrix_df = spark.createDataFrame(rows, schema)
    matrix_df = matrix_df.repartition(12)  # Divide into 12 partitions
    
    start_time = time.time()
    
    # Calculate statistics
    stats = matrix_df.agg(
        sum("value").alias("sum"),
        avg("value").alias("mean"),
        stddev("value").alias("stddev"),
        min("value").alias("min"),
        max("value").alias("max"),
        count("value").alias("count")
    ).collect()[0]
    
    # Calculate matrix norm (Frobenius norm)
    matrix_norm_squared = matrix_df.select((col("value") * col("value")).alias("squared")).agg(sum("squared")).collect()[0][0]
    matrix_norm = np.sqrt(matrix_norm_squared)
    
    end_time = time.time()
    
    print(f"Matrix Statistics:")
    print(f"  Sum: {stats['sum']:.2f}")
    print(f"  Mean: {stats['mean']:.6f}")
    print(f"  Std Dev: {stats['stddev']:.6f}")
    print(f"  Min: {stats['min']:.6f}")
    print(f"  Max: {stats['max']:.6f}")
    print(f"  Count: {stats['count']:,}")
    print(f"  Frobenius Norm: {matrix_norm:.2f}")
    print(f"Execution time: {end_time - start_time:.2f} seconds")
    print("-" * 50)

def parallel_mathematical_series(spark, n=10000000):
    """
    Calculate mathematical series in parallel
    """
    print(f"Mathematical Series Computation (n={n:,})")
    
    # Create RDD of numbers from 1 to n
    numbers = spark.sparkContext.parallelize(range(1, n+1), numSlices=12)
    
    start_time = time.time()
    
    # Calculate various series
    # 1. Harmonic Series: Σ(1/n)
    harmonic_sum = numbers.map(lambda x: 1.0/x).reduce(lambda a, b: a + b)
    
    # 2. Square Series: Σ(1/n²)
    square_series = numbers.map(lambda x: 1.0/(x*x)).reduce(lambda a, b: a + b)
    
    # 3. Fibonacci-like recursive computation
    fibonacci_sum = numbers.map(lambda x: 1.0/fibonacci_approx(x)).reduce(lambda a, b: a + b)
    
    # 4. Exponential decay series
    exp_series = numbers.map(lambda x: np.exp(-x/1000000)).reduce(lambda a, b: a + b)
    
    end_time = time.time()
    
    print(f"Mathematical Series Results:")
    print(f"  Harmonic Series (Σ1/n): {harmonic_sum:.6f}")
    print(f"  Square Series (Σ1/n²): {square_series:.6f} (π²/6 ≈ {np.pi**2/6:.6f})")
    print(f"  Fibonacci-like Series: {fibonacci_sum:.6f}")
    print(f"  Exponential Decay Series: {exp_series:.6f}")
    print(f"Execution time: {end_time - start_time:.2f} seconds")
    print("-" * 50)

def fibonacci_approx(n):
    """Fast Fibonacci approximation"""
    if n <= 0:
        return 0
    if n <= 2:
        return 1
    if n > 100:  # Prevent overflow for large numbers
        return n  # Simple approximation for large n
    
    phi = (1 + np.sqrt(5)) / 2
    try:
        result = (phi**n - (-phi)**(-n)) / np.sqrt(5)
        return int(result) if result < float('inf') else n
    except OverflowError:
        return n  # Fallback for overflow

def parallel_numerical_integration(spark, num_intervals=10000000):
    """
    Calculate numerical integration in parallel
    ∫₀¹ 4/(1+x²) dx = π
    """
    print(f"Numerical Integration (n={num_intervals:,} intervals)")
    
    # Divide intervals
    intervals = spark.sparkContext.parallelize(range(num_intervals), numSlices=12)
    
    def integrate_function(i):
        """Calculate area of rectangle at i"""
        dx = 1.0 / num_intervals
        x = (i + 0.5) * dx
        return 4.0 / (1 + x*x) * dx
    
    start_time = time.time()
    
    # Calculate integral in parallel
    integral_result = intervals.map(integrate_function).reduce(lambda a, b: a + b)
    
    end_time = time.time()
    
    print(f"Numerical Integration Result:")
    print(f"  ∫₀¹ 4/(1+x²) dx = {integral_result:.6f}")
    print(f"  Actual π value = {np.pi:.6f}")
    print(f"  Error = {abs(integral_result - np.pi):.6f}")
    print(f"Execution time: {end_time - start_time:.2f} seconds")
    print("-" * 50)

def main():
    """Main function"""
    print("=" * 60)
    print("SPARK MATHEMATICS COMPUTATION")
    print("Mathematical Computations with Apache Spark")
    print("=" * 60)
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        print(f"Spark Version: {spark.version}")
        print(f"Available Executors: {len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1}")
        print("=" * 60)
        
        # 1. Monte Carlo Pi Estimation
        parallel_monte_carlo_pi(spark, num_samples=5000000, num_partitions=12)
        
        # 2. Matrix Operations
        parallel_matrix_operations(spark, matrix_size=500)
        
        # 3. Mathematical Series
        parallel_mathematical_series(spark, n=1000000)
        
        # 4. Numerical Integration
        parallel_numerical_integration(spark, num_intervals=5000000)
        
        print("Computation completed!")
        
    except Exception as e:
        print(f"Error occurred: {e}")
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
