FROM openjdk:11-jre-slim

# Install Python and required packages
RUN apt-get update && \
    apt-get install -y python3 python3-pip wget curl procps && \
    apt-get clean && \
    rm -rf /var/lib/apt/lists/*

# Set environment variables
ENV SPARK_VERSION=3.5.0
ENV HADOOP_VERSION=3
ENV SPARK_HOME=/opt/spark
ENV PYTHONPATH=$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-*.zip
ENV PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin

# Download and install Spark
RUN wget -q "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" && \
    tar -xzf "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" && \
    mv "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}" $SPARK_HOME && \
    rm "spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz"

# Install Python packages
RUN pip3 install pyspark==3.5.0 numpy pandas matplotlib jupyter jupyterlab

# Create directories
RUN mkdir -p /opt/spark-apps /opt/spark-data /opt/notebooks

# Set working directory
WORKDIR /opt

# Expose ports
EXPOSE 8080 7077 4040 8888

# Default command
CMD ["bash"]
