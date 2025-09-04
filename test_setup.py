#!/usr/bin/env python3
"""
Test script to verify Spark setup with official Docker image
ทดสอบการตั้งค่า Spark ด้วย official Docker image
"""

import sys
from pyspark import SparkContext, SparkConf
from pyspark.sql import SparkSession

def test_spark_setup():
    """Test basic Spark functionality"""
    print("Testing Spark setup with official Docker image...")
    print("กำลังทดสอบการตั้งค่า Spark ด้วย official Docker image...")
    
    try:
        # Create Spark session
        spark = SparkSession.builder \
            .appName("Spark Setup Test") \
            .master("spark://spark-master:7077") \
            .getOrCreate()
        
        print(f"✅ Spark version: {spark.version}")
        print(f"✅ Spark session created successfully!")
        
        # Test basic RDD operation
        sc = spark.sparkContext
        numbers = sc.parallelize([1, 2, 3, 4, 5])
        sum_result = numbers.sum()
        
        print(f"✅ RDD test passed! Sum of [1,2,3,4,5] = {sum_result}")
        
        # Test DataFrame operation
        data = [(1, "Alice", 25), (2, "Bob", 30), (3, "Charlie", 35)]
        columns = ["id", "name", "age"]
        df = spark.createDataFrame(data, columns)
        
        print("✅ DataFrame test:")
        df.show()
        
        # Clean up
        spark.stop()
        print("✅ All tests passed! Spark is working correctly with official image.")
        print("✅ ทุกการทดสอบผ่าน! Spark ทำงานได้ปกติกับ official image")
        
        return True
        
    except Exception as e:
        print(f"❌ Error: {str(e)}")
        print(f"❌ ข้อผิดพลาด: {str(e)}")
        return False

if __name__ == "__main__":
    success = test_spark_setup()
    sys.exit(0 if success else 1)
