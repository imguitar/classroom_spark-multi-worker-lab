FROM apache/spark:3.5.0-scala2.12-java11-python3-ubuntu

# Switch to root user to install packages
USER root

# Install additional Python packages from requirements
COPY requirements.txt /tmp/requirements.txt
RUN pip3 install -r /tmp/requirements.txt && rm /tmp/requirements.txt

# Set environment variables
ENV PYTHONPATH=$SPARK_HOME/python:$SPARK_HOME/python/lib/py4j-*.zip

# Create directories and set permissions
RUN mkdir -p /opt/spark-apps /opt/spark-data /opt/notebooks && \
    chown -R spark:spark /opt/spark-apps /opt/spark-data /opt/notebooks

# Switch back to spark user
USER spark

# Set working directory
WORKDIR /opt/spark

# Expose ports
EXPOSE 8080 7077 4040 8888

# Default command
CMD ["/bin/bash"]
