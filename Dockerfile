# Big Data Processing Project - IMDB Analysis
# Based on jupyter/pyspark-notebook for Spark + Jupyter integration

FROM jupyter/pyspark-notebook:latest

# Set working directory
WORKDIR /home/jovyan/work

# Copy requirements file
COPY requirements.txt /tmp/requirements.txt

# Install additional Python dependencies
RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Set environment variables for Spark
ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

# Expose Jupyter port
EXPOSE 8888

# Default command (inherited from base image)
CMD ["start-notebook.sh", "--NotebookApp.token=''", "--NotebookApp.password=''"]


