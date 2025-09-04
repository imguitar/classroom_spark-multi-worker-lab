"""
Distributed Prime Number Generation and Mathematical Algorithms
Distributed prime number generation and mathematical algorithms
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import sum, avg, stddev, min as spark_min, max as spark_max, count, col
from pyspark.sql.types import *
import numpy as np
import time
import math

def create_spark_session():
    """Create Spark Session"""
    spark = SparkSession.builder \
        .appName("DistributedMathAlgorithms") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def is_prime(n):
    """Check if number is prime"""
    if n < 2:
        return False
    if n == 2:
        return True
    if n % 2 == 0:
        return False
    
    sqrt_n = int(math.sqrt(n)) + 1
    for i in range(3, sqrt_n, 2):
        if n % i == 0:
            return False
    return True

def distributed_prime_generation(spark, start=1, end=100000):
    """
    Generate prime numbers in distributed manner
    """
    print(f"Distributed Prime Generation ({start:,} to {end:,})")
    
    # Create RDD of numbers in specified range
    numbers = spark.sparkContext.parallelize(range(start, end + 1), numSlices=12)
    
    start_time = time.time()
    
    # Find primes in parallel
    primes = numbers.filter(is_prime).collect()
    
    end_time = time.time()
    
    print(f"Primes found: {len(primes):,}")
    print(f"First 10 primes: {primes[:10]}")
    print(f"Last 10 primes: {primes[-10:]}")
    print(f"Execution time: {end_time - start_time:.2f} seconds")
    print("-" * 50)
    
    return primes

def distributed_factorial_computation(spark, numbers=[10, 50, 100, 200, 500]):
    """
    คำนวณ factorial แบบกระจาย
    """
    print("Distributed Factorial Computation")
    
    def compute_factorial(n):
        """คำนวณ factorial"""
        if n <= 1:
            return 1
        
        # แบ่งการคำนวณเป็นส่วนๆ
        chunk_size = max(1, n // 10)  # แบ่งเป็น 10 chunks
        chunks = []
        
        for i in range(1, n + 1, chunk_size):
            end = min(i + chunk_size - 1, n)
            chunks.append((i, end))
        
        # คำนวณแต่ละ chunk
        def multiply_range(chunk):
            start, end = chunk
            result = 1
            for i in range(start, end + 1):
                result *= i
            return result
        
        # ใช้ Spark คำนวณแต่ละ chunk
        chunk_rdd = spark.sparkContext.parallelize(chunks, numSlices=len(chunks))
        chunk_results = chunk_rdd.map(multiply_range).collect()
        
        # รวมผลลัพธ์
        final_result = 1
        for result in chunk_results:
            final_result *= result
            
        return final_result
    
    start_time = time.time()
    
    results = {}
    for n in numbers:
        factorial_result = compute_factorial(n)
        results[n] = factorial_result
        
        # แสดงผลลัพธ์ (จำกัดตัวเลข)
        result_str = str(factorial_result)
        if len(result_str) > 50:
            display_result = f"{result_str[:25]}...{result_str[-25:]} ({len(result_str)} digits)"
        else:
            display_result = result_str
            
        print(f"{n}! = {display_result}")
    
    end_time = time.time()
    print(f"เวลาที่ใช้ทั้งหมด: {end_time - start_time:.2f} วินาที")
    print("-" * 50)
    
    return results

def distributed_mathematical_sequences(spark, sequence_length=1000000):
    """
    สร้างและคำนวณลำดับทางคณิตศาสตร์แบบกระจาย
    """
    print(f"Distributed Mathematical Sequences (n={sequence_length:,})")
    
    # สร้าง RDD ของ indices
    indices = spark.sparkContext.parallelize(range(1, sequence_length + 1), numSlices=12)
    
    start_time = time.time()
    
    # 1. Fibonacci Sequence (safe approximation with overflow protection)
    def fibonacci_term(n):
        if n > 70:  # Prevent overflow for large values
            return float('inf')  # Use infinity for very large numbers
        phi = (1 + math.sqrt(5)) / 2
        try:
            return int((phi**n - (-phi)**(-n)) / math.sqrt(5))
        except (OverflowError, ValueError):
            return float('inf')
    
    fibonacci_sum = indices.map(lambda n: 1.0/fibonacci_term(n) if fibonacci_term(n) > 0 and fibonacci_term(n) != float('inf') else 0).reduce(lambda a, b: a + b)
    
    # 2. Prime Counting Function π(x) approximation
    def prime_density_approx(n):
        if n < 2:
            return 0
        return 1.0 / math.log(n)
    
    prime_density_sum = indices.map(prime_density_approx).reduce(lambda a, b: a + b)
    
    # 3. Catalan Numbers (safe approximation with overflow protection)
    def catalan_approx(n):
        if n == 0:
            return 1
        if n > 50:  # Prevent overflow for large values
            return float('inf')
        try:
            return (4**n) / (math.sqrt(math.pi) * (n**1.5))
        except (OverflowError, ValueError):
            return float('inf')
    
    catalan_sum = indices.map(lambda n: 1.0/catalan_approx(n) if catalan_approx(n) != float('inf') else 0).reduce(lambda a, b: a + b)
    
    # 4. Triangular Numbers
    triangular_sum = indices.map(lambda n: 1.0/(n*(n+1)/2)).reduce(lambda a, b: a + b)
    
    end_time = time.time()
    
    print(f"Mathematical Sequences Results:")
    print(f"  Fibonacci Reciprocal Sum: {fibonacci_sum:.6f}")
    print(f"  Prime Density Sum: {prime_density_sum:.6f}")
    print(f"  Catalan Reciprocal Sum: {catalan_sum:.6f}")
    print(f"  Triangular Reciprocal Sum: {triangular_sum:.6f}")
    print(f"เวลาที่ใช้: {end_time - start_time:.2f} วินาที")
    print("-" * 50)

def distributed_statistical_computations(spark, sample_size=5000000):
    """
    การคำนวณทางสถิติแบบกระจาย
    """
    print(f"Distributed Statistical Computations (n={sample_size:,})")
    
    # สร้างข้อมูลตัวอย่างหลายประเภท
    def generate_sample_data(seed):
        np.random.seed(seed)
        # Normal distribution
        normal_data = np.random.normal(100, 15, sample_size // 12)
        # Exponential distribution  
        exp_data = np.random.exponential(2, sample_size // 12)
        # Uniform distribution
        uniform_data = np.random.uniform(0, 100, sample_size // 12)
        
        return list(zip(normal_data, exp_data, uniform_data))
    
    # สร้าง RDD ของข้อมูล
    seeds = list(range(12))  # 12 partitions
    data_rdd = spark.sparkContext.parallelize(seeds, numSlices=12).flatMap(generate_sample_data)
    
    start_time = time.time()
    
    # Cache ข้อมูลเพื่อใช้หลายครั้ง
    data_rdd.cache()
    
    # คำนวณสถิติต่างๆ
    # Normal Distribution Stats
    normal_stats = data_rdd.map(lambda x: x[0]).aggregate(
        (0.0, 0.0, 0.0, float('inf'), float('-inf'), 0),  # sum, sum_sq, sum_quad, min, max, count
        lambda acc, x: (
            acc[0] + x,
            acc[1] + x*x, 
            acc[2] + x**4,
            min(acc[3], x),
            max(acc[4], x),
            acc[5] + 1
        ),
        lambda acc1, acc2: (
            acc1[0] + acc2[0],
            acc1[1] + acc2[1],
            acc1[2] + acc2[2],
            min(acc1[3], acc2[3]),
            max(acc1[4], acc2[4]),
            acc1[5] + acc2[5]
        )
    )
    
    n = normal_stats[5]
    mean = normal_stats[0] / n
    variance = (normal_stats[1] / n) - (mean ** 2)
    std_dev = math.sqrt(variance)
    kurtosis = ((normal_stats[2] / n) / (variance ** 2)) - 3
    
    # Exponential Distribution Stats
    exp_mean = data_rdd.map(lambda x: x[1]).mean()
    exp_max = data_rdd.map(lambda x: x[1]).max()
    
    # Uniform Distribution Stats  
    uniform_mean = data_rdd.map(lambda x: x[2]).mean()
    uniform_variance = data_rdd.map(lambda x: (x[2] - uniform_mean)**2).mean()
    
    # Correlation between distributions
    correlation = data_rdd.map(lambda x: (x[0] - mean) * (x[1] - exp_mean)).mean() / (std_dev * math.sqrt(exp_mean**2))
    
    end_time = time.time()
    
    print(f"Statistical Results:")
    print(f"  Normal Distribution:")
    print(f"    Mean: {mean:.4f}")
    print(f"    Std Dev: {std_dev:.4f}")
    print(f"    Min: {normal_stats[3]:.4f}")
    print(f"    Max: {normal_stats[4]:.4f}")
    print(f"    Kurtosis: {kurtosis:.4f}")
    print(f"  Exponential Distribution:")
    print(f"    Mean: {exp_mean:.4f}")
    print(f"    Max: {exp_max:.4f}")
    print(f"  Uniform Distribution:")
    print(f"    Mean: {uniform_mean:.4f}")
    print(f"    Variance: {uniform_variance:.4f}")
    print(f"  Correlation (Normal vs Exp): {correlation:.6f}")
    print(f"  Sample Size: {n:,}")
    print(f"เวลาที่ใช้: {end_time - start_time:.2f} วินาที")
    print("-" * 50)

def main():
    """Main function"""
    print("=" * 60)
    print("DISTRIBUTED MATHEMATICAL ALGORITHMS")
    print("Distributed Mathematical Algorithms")
    print("=" * 60)
    
    # Create Spark session
    spark = create_spark_session()
    
    try:
        print(f"Spark Version: {spark.version}")
        print(f"Available Executors: {len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1}")
        print("=" * 60)
        
        # 1. Prime Number Generation
        primes = distributed_prime_generation(spark, start=1, end=50000)
        
        # 2. Factorial Computation
        distributed_factorial_computation(spark, numbers=[10, 20, 50, 100])
        
        # 3. Mathematical Sequences
        distributed_mathematical_sequences(spark, sequence_length=500000)
        
        # 4. Statistical Computations
        distributed_statistical_computations(spark, sample_size=2000000)
        
        print("Computation completed!")
        
    except Exception as e:
        print(f"Error occurred: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
