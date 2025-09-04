"""
Advanced Mathematical Computations with Spark
Advanced mathematical computations with Spark
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, rand, randn
from pyspark.sql.types import *
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.stat import Correlation
import numpy as np
import time
import math

def create_spark_session():
    """Create Spark Session for advanced computations"""
    spark = SparkSession.builder \
        .appName("AdvancedMathematicalComputations") \
        .master("spark://spark-master:7077") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()
    
    spark.sparkContext.setLogLevel("WARN")
    return spark

def fractal_computation(spark, max_iterations=100, grid_size=1000):
    """
    Calculate Mandelbrot Set in distributed manner
    """
    print(f"Mandelbrot Set Computation ({grid_size}x{grid_size})")
    
    def mandelbrot_point(params):
        """Calculate single point in Mandelbrot set"""
        x, y = params
        c = complex(x, y)
        z = 0
        
        for i in range(max_iterations):
            # Use __builtins__.abs to ensure we use Python's built-in abs function
            if __builtins__['abs'](z) > 2:
                return (x, y, i)
            z = z*z + c
        
        return (x, y, max_iterations)
    
    # สร้างจุดในระนาบเชิงซ้อน
    points = []
    for i in range(grid_size):
        for j in range(grid_size):
            x = (i - grid_size/2) * 4.0 / grid_size
            y = (j - grid_size/2) * 4.0 / grid_size
            points.append((x, y))
    
    # คำนวณแบบ parallel
    points_rdd = spark.sparkContext.parallelize(points, numSlices=12)
    
    start_time = time.time()
    mandelbrot_data = points_rdd.map(mandelbrot_point).collect()
    end_time = time.time()
    
    # วิเคราะห์ผลลัพธ์
    iterations = [point[2] for point in mandelbrot_data]
    avg_iterations = sum(iterations) / len(iterations)
    convergent_points = sum(1 for i in iterations if i < max_iterations)
    
    print(f"Results:")
    print(f"  Grid Size: {grid_size}x{grid_size}")
    print(f"  Total Points: {len(mandelbrot_data):,}")
    print(f"  Convergent Points: {convergent_points:,}")
    print(f"  Divergent Points: {len(mandelbrot_data) - convergent_points:,}")
    print(f"  Average Iterations: {avg_iterations:.2f}")
    print(f"  Computation Time: {end_time - start_time:.2f} seconds")
    print("-" * 50)
    
    return mandelbrot_data

def differential_equations_solver(spark, n_points=1000000):
    """
    แก้สมการเชิงอนุพันธ์แบบตัวเลขด้วย Euler's method
    dy/dx = -2xy, y(0) = 1
    วิธีแก้แท้จริง: y = e^(-x²)
    """
    print(f"Differential Equation Solver (n={n_points:,})")
    
    def euler_step(params):
        """Euler's method step"""
        x, h = params
        # dy/dx = -2xy
        y_exact = math.exp(-x*x)  # วิธีแก้แท้จริง
        
        # Euler approximation
        y_euler = 1.0
        current_x = 0.0
        
        while current_x < x:
            y_euler = y_euler + h * (-2 * current_x * y_euler)
            current_x += h
            
        return (x, y_exact, y_euler, abs(y_exact - y_euler))
    
    # สร้าง parameters สำหรับการคำนวณ
    x_max = 3.0
    h = x_max / n_points
    x_values = [(i * h, h) for i in range(1, n_points + 1)]
    
    # คำนวณแบบ parallel
    params_rdd = spark.sparkContext.parallelize(x_values, numSlices=12)
    
    start_time = time.time()
    solutions = params_rdd.map(euler_step).collect()
    end_time = time.time()
    
    # วิเคราะห์ความแม่นยำ
    errors = [sol[3] for sol in solutions]
    max_error = max(errors)
    avg_error = sum(errors) / len(errors)
    
    print(f"Differential Equation Results:")
    print(f"  Equation: dy/dx = -2xy, y(0) = 1")
    print(f"  Exact Solution: y = e^(-x²)")
    print(f"  Method: Euler's Method")
    print(f"  Step Size (h): {h:.6f}")
    print(f"  Number of Points: {len(solutions):,}")
    print(f"  Maximum Error: {max_error:.6f}")
    print(f"  Average Error: {avg_error:.6f}")
    print(f"  Computation Time: {end_time - start_time:.2f} seconds")
    print("-" * 50)

def fourier_analysis(spark, n_samples=1000000, frequencies=[1, 3, 5, 7]):
    """
    การวิเคราะห์ Fourier Transform แบบกระจาย
    """
    print(f"Fourier Transform Analysis (n={n_samples:,})")
    
    def generate_composite_wave(t):
        """สร้างสัญญาณผสมจากหลายความถี่"""
        signal = 0
        for freq in frequencies:
            amplitude = 1.0 / freq  # amplitude ลดลงตามความถี่
            signal += amplitude * math.sin(2 * math.pi * freq * t)
        return signal
    
    def compute_fourier_coefficient(params):
        """คำนวณค่าสัมประสิทธิ์ Fourier สำหรับความถี่หนึ่ง"""
        target_freq, dt = params
        
        # คำนวณ Fourier coefficients
        cos_integral = 0
        sin_integral = 0
        
        for i in range(n_samples):
            t = i * dt
            signal_value = generate_composite_wave(t)
            
            cos_integral += signal_value * math.cos(2 * math.pi * target_freq * t) * dt
            sin_integral += signal_value * math.sin(2 * math.pi * target_freq * t) * dt
        
        # คำนวณ amplitude และ phase
        amplitude = math.sqrt(cos_integral**2 + sin_integral**2) * 2 / 1.0  # normalize
        phase = math.atan2(sin_integral, cos_integral)
        
        return (target_freq, amplitude, phase, cos_integral, sin_integral)
    
    # Parameters สำหรับการวิเคราะห์
    sampling_rate = 50.0  # Hz
    dt = 1.0 / sampling_rate
    
    # ความถี่ที่จะวิเคราะห์
    test_frequencies = list(range(1, 11))  # 1-10 Hz
    freq_params = [(freq, dt) for freq in test_frequencies]
    
    # คำนวณแบบ parallel
    freq_rdd = spark.sparkContext.parallelize(freq_params, numSlices=12)
    
    start_time = time.time()
    fourier_coeffs = freq_rdd.map(compute_fourier_coefficient).collect()
    end_time = time.time()
    
    print(f"Fourier Analysis Results:")
    print(f"  Original Frequencies: {frequencies}")
    print(f"  Sampling Rate: {sampling_rate} Hz")
    print(f"  Sample Count: {n_samples:,}")
    print()
    print("  Freq | Amplitude | Phase    | Detected")
    print("  -----|-----------|----------|----------")
    
    detected_freqs = []
    for freq, amp, phase, cos_coeff, sin_coeff in sorted(fourier_coeffs):
        is_detected = amp > 0.1  # threshold สำหรับการตรวจจับ
        if is_detected:
            detected_freqs.append(freq)
        
        status = "YES" if is_detected else "NO"
        print(f"  {freq:4d} | {amp:9.3f} | {phase:8.3f} | {status}")
    
    print(f"\n  Detected Frequencies: {detected_freqs}")
    print(f"  Computation Time: {end_time - start_time:.2f} seconds")
    print("-" * 50)

def optimization_algorithms(spark, n_particles=10000):
    """
    Particle Swarm Optimization แบบกระจาย
    ปัญหา: หาค่าต่ำสุดของฟังก์ชัน f(x,y) = x² + y² + 10*sin(x) + 10*sin(y)
    """
    print(f"Particle Swarm Optimization (n={n_particles:,})")
    
    def objective_function(x, y):
        """ฟังก์ชันเป้าหมายที่ต้องการหาค่าต่ำสุด"""
        return x*x + y*y + 10*math.sin(x) + 10*math.sin(y)
    
    def update_particle(particle_data):
        """อัปเดตตำแหน่งและความเร็วของอนุภาค"""
        x, y, vx, vy, best_x, best_y, best_fitness, iteration = particle_data
        
        # Parameters
        w = 0.7  # inertia weight
        c1 = 2.0  # cognitive parameter
        c2 = 2.0  # social parameter
        
        # Random factors
        np.random.seed(int(time.time() * 1000) % 10000 + hash((x, y)) % 1000)
        r1 = np.random.random()
        r2 = np.random.random()
        
        # Global best (สำหรับตัวอย่างนี้ใช้ค่าที่ทราบ)
        global_best_x, global_best_y = 0.0, 0.0
        
        # อัปเดตความเร็ว
        vx = w * vx + c1 * r1 * (best_x - x) + c2 * r2 * (global_best_x - x)
        vy = w * vy + c1 * r1 * (best_y - y) + c2 * r2 * (global_best_y - y)
        
        # จำกัดความเร็ว
        max_velocity = 2.0
        vx = max(min(vx, max_velocity), -max_velocity)
        vy = max(min(vy, max_velocity), -max_velocity)
        
        # อัปเดตตำแหน่ง
        x += vx
        y += vy
        
        # จำกัดขอบเขต
        x = max(min(x, 10.0), -10.0)
        y = max(min(y, 10.0), -10.0)
        
        # คำนวณ fitness
        current_fitness = objective_function(x, y)
        
        # อัปเดต personal best
        if current_fitness < best_fitness:
            best_x, best_y, best_fitness = x, y, current_fitness
        
        return (x, y, vx, vy, best_x, best_y, best_fitness, current_fitness)
    
    # สร้าง particles เริ่มต้น
    np.random.seed(42)
    particles = []
    for i in range(n_particles):
        x = np.random.uniform(-10, 10)
        y = np.random.uniform(-10, 10)
        vx = np.random.uniform(-2, 2)
        vy = np.random.uniform(-2, 2)
        fitness = objective_function(x, y)
        particles.append((x, y, vx, vy, x, y, fitness, 0))  # x, y, vx, vy, best_x, best_y, best_fitness, iteration
    
    particles_rdd = spark.sparkContext.parallelize(particles, numSlices=12)
    
    # เรียกใช้ PSO หลายรอบ
    n_iterations = 50
    start_time = time.time()
    
    for iteration in range(n_iterations):
        # อัปเดต particles
        particles_rdd = particles_rdd.map(update_particle)
        
        if iteration % 10 == 0:
            # ตรวจสอบความคืบหน้า
            current_particles = particles_rdd.collect()
            best_fitness = min(p[7] for p in current_particles)  # current_fitness
            print(f"  Iteration {iteration:2d}: Best fitness = {best_fitness:.6f}")
    
    # รวบรวมผลลัพธ์สุดท้าย
    final_particles = particles_rdd.collect()
    end_time = time.time()
    
    # หาผลลัพธ์ที่ดีที่สุด
    best_particle = min(final_particles, key=lambda p: p[6])  # best_fitness
    best_x, best_y, _, _, _, _, best_fitness, _ = best_particle
    
    print(f"\nOptimization Results:")
    print(f"  Function: f(x,y) = x² + y² + 10*sin(x) + 10*sin(y)")
    print(f"  Number of Particles: {n_particles:,}")
    print(f"  Number of Iterations: {n_iterations}")
    print(f"  Best Solution: x = {best_x:.6f}, y = {best_y:.6f}")
    print(f"  Best Fitness: {best_fitness:.6f}")
    print(f"  Known Global Minimum: ≈ -20 at (0, 0)")
    print(f"  Computation Time: {end_time - start_time:.2f} seconds")
    print("-" * 50)

def main():
    """Main function"""
    print("=" * 60)
    print("ADVANCED MATHEMATICAL COMPUTATIONS")
    print("Advanced Mathematical Computations")
    print("=" * 60)
    
    spark = create_spark_session()
    
    try:
        print(f"Spark Version: {spark.version}")
        print(f"Available Executors: {len(spark.sparkContext._jsc.sc().statusTracker().getExecutorInfos()) - 1}")
        print("=" * 60)
        
        # 1. Fractal Computation (Mandelbrot Set)
        fractal_computation(spark, max_iterations=50, grid_size=500)
        
        # 2. Differential Equations Solver
        differential_equations_solver(spark, n_points=100000)
        
        # 3. Fourier Analysis
        fourier_analysis(spark, n_samples=50000, frequencies=[2, 4, 6])
        
        # 4. Optimization Algorithms
        optimization_algorithms(spark, n_particles=5000)
        
        print("Advanced computation completed!")
        
    except Exception as e:
        print(f"Error occurred: {e}")
        import traceback
        traceback.print_exc()
    
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
