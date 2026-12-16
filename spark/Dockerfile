# La imagen oficial no trae numpy y pyspark.ml (NGram, MinHashLSH) no importa sin él
FROM apache/spark:3.5.7-scala2.12-java17-python3-ubuntu
USER root
RUN pip install --no-cache-dir numpy==2.2.6
USER spark
