FROM apache/spark:3.5.0
USER root
RUN pip install psycopg2-binary pandas

RUN wget -q https://jdbc.postgresql.org/download/postgresql-42.7.1.jar -P /opt/spark/jars/


RUN mkdir -p /home/spark/.ivy2/cache && chown -R spark:spark /home/spark
USER spark