FROM spark:3.5.3-scala2.12-java17-python3-ubuntu

USER root
# Kafka bağlantı kütüphanelerini build sırasında indirip Spark'ın jars klasörüne koy.
# Böylece çalışırken internet gerekmez.
RUN echo "print('warmup')" > /tmp/warmup.py \
 && /opt/spark/bin/spark-submit --master local[1] \
      --conf spark.jars.ivy=/tmp/ivy \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
      /tmp/warmup.py \
 && cp /tmp/ivy/jars/*.jar /opt/spark/jars/ \
 && rm -rf /tmp/ivy /tmp/warmup.py

USER spark
WORKDIR /app
