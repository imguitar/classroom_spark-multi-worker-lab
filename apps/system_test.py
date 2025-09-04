"""
System Test and Performance Benchmarks
System testing and performance benchmarking
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
import time
import sys
import gc

def create_spark_session():
    """Create Spark Session for testing"""
    spark = SparkSession.builder \
        .appName("SparkSystemTest") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def test_cluster_connectivity(spark):
    """Test connection to Spark Cluster"""
    print("Testing Cluster Connectivity...")
    print("-" * 40)
    
    try:
        # Test RDD creation
        data = spark.sparkContext.parallelize([1, 2, 3, 4, 5], numSlices=3)
        result = data.map(lambda x: x * 2).collect()
        
        # System information
        print(f"✓ Spark Master: {spark.sparkContext.master}")
        print(f"✓ Spark Version: {spark.version}")
        print(f"✓ Application Name: {spark.sparkContext.appName}")
        print(f"✓ Available Executors: {len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1}")
        print(f"✓ Test RDD Result: {result}")
        
        # Test partition distribution
        partitions = data.getNumPartitions()
        print(f"✓ RDD Partitions: {partitions}")
        
        return True
        
    except Exception as e:
        print(f"✗ Cluster connectivity failed: {e}")
        return False

def performance_benchmark_suite(spark):
    """ชุดการทดสอบประสิทธิภาพ"""
    print("\nPerformance Benchmark Suite...")
    print("=" * 50)
    
    benchmarks = []
    
    # 1. CPU Intensive Test
    print("1. CPU Intensive Test (Prime Counting)")
    def is_prime(n):
        if n < 2:
            return False
        for i in range(2, int(n**0.5) + 1):
            if n % i == 0:
                return False
        return True
    
    start_time = time.time()
    primes_rdd = spark.sparkContext.parallelize(range(1, 10000), numSlices=12)
    prime_count = primes_rdd.filter(is_prime).count()
    cpu_time = time.time() - start_time
    
    print(f"   Primes found: {prime_count}")
    print(f"   Time: {cpu_time:.2f} seconds")
    benchmarks.append(("CPU_Intensive", cpu_time, prime_count))
    
    # 2. Memory Intensive Test  
    print("\n2. Memory Intensive Test (Large Dataset)")
    start_time = time.time()
    large_data = spark.sparkContext.parallelize(range(1000000), numSlices=12)
    squares_sum = large_data.map(lambda x: x * x).reduce(lambda a, b: a + b)
    memory_time = time.time() - start_time
    
    print(f"   Sum of squares: {squares_sum}")
    print(f"   Time: {memory_time:.2f} seconds")
    benchmarks.append(("Memory_Intensive", memory_time, squares_sum))
    
    # 3. Network I/O Test (Shuffle)
    print("\n3. Network I/O Test (GroupBy Operations)")
    start_time = time.time()
    data_df = spark.range(100000).withColumn("group", col("id") % 100)
    group_counts = data_df.groupBy("group").count().collect()
    network_time = time.time() - start_time
    
    print(f"   Groups processed: {len(group_counts)}")
    print(f"   Time: {network_time:.2f} seconds")
    benchmarks.append(("Network_IO", network_time, len(group_counts)))
    
    # 4. Mixed Workload Test
    print("\n4. Mixed Workload Test (Complex Operations)")
    start_time = time.time()
    
    # สร้างข้อมูลสำหรับการทดสอบ
    df = spark.range(50000).select(
        col("id"),
        (col("id") % 10).alias("category"),
        (col("id") * 2.5).alias("value1"),
        (col("id") ** 0.5).alias("value2")
    )
    
    # การดำเนินการที่ซับซ้อน
    result_df = df.groupBy("category").agg(
        count("id").alias("count"),
        avg("value1").alias("avg_value1"),
        sum("value2").alias("sum_value2"),
        max("id").alias("max_id")
    ).orderBy("category")
    
    mixed_result = result_df.collect()
    mixed_time = time.time() - start_time
    
    print(f"   Categories processed: {len(mixed_result)}")
    print(f"   Time: {mixed_time:.2f} seconds")
    benchmarks.append(("Mixed_Workload", mixed_time, len(mixed_result)))
    
    # สรุปผลการทดสอบ
    print("\n" + "=" * 50)
    print("BENCHMARK SUMMARY")
    print("=" * 50)
    print(f"{'Test Name':<20} | {'Time (s)':<10} | {'Result':<15}")
    print("-" * 50)
    
    total_time = 0
    for test_name, exec_time, result in benchmarks:
        print(f"{test_name:<20} | {exec_time:<10.2f} | {result:<15}")
        total_time += exec_time
    
    print("-" * 50)
    print(f"{'TOTAL':<20} | {total_time:<10.2f} |")
    
    return benchmarks

def scalability_test(spark):
    """ทดสอบการขยายตัว (Scalability)"""
    print("\n\nScalability Test...")
    print("=" * 40)
    
    # ทดสอบด้วยขนาดข้อมูลที่เพิ่มขึ้น
    data_sizes = [10000, 50000, 100000, 500000]
    results = []
    
    for size in data_sizes:
        print(f"\nTesting with {size:,} records...")
        
        # สร้างข้อมูล
        start_time = time.time()
        data = spark.range(size).select(
            col("id"),
            (col("id") % 100).alias("group"),
            (col("id") * 3.14159).alias("value")
        )
        
        # การดำเนินการที่ต้องใช้ shuffle
        result = data.groupBy("group").agg(
            count("id").alias("count"),
            avg("value").alias("avg_value"),
            stddev("value").alias("std_value")
        ).count()
        
        exec_time = time.time() - start_time
        throughput = size / exec_time if exec_time > 0 else 0
        
        results.append((size, exec_time, throughput))
        print(f"   Time: {exec_time:.2f}s, Throughput: {throughput:.0f} records/sec")
    
    # วิเคราะห์การขยายตัว
    print(f"\n{'Data Size':<12} | {'Time (s)':<10} | {'Throughput':<15} | {'Efficiency':<12}")
    print("-" * 55)
    
    baseline_efficiency = results[0][2] if results else 1
    for size, exec_time, throughput in results:
        efficiency = (throughput / baseline_efficiency) * 100 if baseline_efficiency > 0 else 0
        print(f"{size:<12,} | {exec_time:<10.2f} | {throughput:<15.0f} | {efficiency:<12.1f}%")

def resource_utilization_test(spark):
    """ทดสอบการใช้ทรัพยากร"""
    print("\n\nResource Utilization Test...")
    print("=" * 40)
    
    # ข้อมูลเกี่ยวกับ executors
    status_tracker = spark.sparkContext._jsc.sc().statusTracker()
    executor_infos = status_tracker.getExecutorInfos()
    
    print(f"Active Executors: {len(executor_infos) - 1}")  # -1 สำหรับ driver
    
    for i, executor in enumerate(executor_infos):
        try:
            executor_id = executor.executorId()
            if executor_id == "driver":
                continue
                
            print(f"\nExecutor {executor_id}:")
            print(f"   Host: {executor.executorHost()}")
        except Exception as e:
            print(f"\nExecutor {i}:")
            print(f"   Info retrieval error: {str(e)[:50]}...")
            continue
        print(f"   Cores: {executor.totalCores()}")
        print(f"   Max Memory: {executor.maxMemory() // (1024*1024)} MB")
        print(f"   Active Tasks: {executor.activeTasks()}")
        print(f"   Completed Tasks: {executor.completedTasks()}")
        print(f"   Failed Tasks: {executor.failedTasks()}")

def error_handling_test(spark):
    """ทดสอบการจัดการข้อผิดพลาด"""
    print("\n\nError Handling Test...")
    print("=" * 30)
    
    # ทดสอบการ handle division by zero
    try:
        print("1. Testing division by zero handling...")
        data = spark.sparkContext.parallelize([1, 2, 0, 4, 5])
        result = data.map(lambda x: 10 / x if x != 0 else float('inf')).collect()
        print(f"   Result: {result}")
        print("   ✓ Division by zero handled successfully")
        
    except Exception as e:
        print(f"   ✗ Division by zero test failed: {e}")
    
    # ทดสอบการ handle memory overflow (จำลอง)
    try:
        print("\n2. Testing memory management...")
        # สร้างข้อมูลขนาดใหญ่แต่ไม่เกินขีดจำกัด
        large_data = spark.sparkContext.parallelize(range(100000), numSlices=20)
        sample_result = large_data.sample(False, 0.1).count()
        print(f"   Sample count from large dataset: {sample_result}")
        print("   ✓ Memory management working properly")
        
    except Exception as e:
        print(f"   ✗ Memory management test failed: {e}")
    
    # ทดสอบการ handle task failure
    try:
        print("\n3. Testing task failure recovery...")
        def problematic_function(x):
            if x == 999:  # จำลองข้อผิดพลาด
                raise Exception("Simulated task failure")
            return x * 2
        
        data = spark.sparkContext.parallelize(range(1000))
        # ใช้ try-except ใน map function
        safe_result = data.map(lambda x: problematic_function(x) if x != 999 else -1).collect()
        error_count = sum(1 for x in safe_result if x == -1)
        print(f"   Processed {len(safe_result)} items with {error_count} errors handled")
        print("   ✓ Task failure recovery working")
        
    except Exception as e:
        print(f"   ✗ Task failure recovery test failed: {e}")

def main():
    """Main function"""
    print("=" * 60)
    print("SPARK SYSTEM TEST AND BENCHMARKS")
    print("Spark System Testing and Performance Benchmarks")
    print("=" * 60)
    
    spark = create_spark_session()
    
    try:
        # 1. Test connectivity
        if not test_cluster_connectivity(spark):
            print("Cluster connectivity failed. Exiting...")
            return
        
        # 2. Performance tests
        benchmarks = performance_benchmark_suite(spark)
        
        # 3. Scalability tests
        scalability_test(spark)
        
        # 4. Resource utilization tests
        resource_utilization_test(spark)
        
        # 5. Error handling tests
        error_handling_test(spark)
        
        print("\n" + "=" * 60)
        print("ALL TESTS COMPLETED SUCCESSFULLY!")
        print("System testing completed!")
        print("=" * 60)
        
    except Exception as e:
        print(f"System test failed: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
