# Flink 1.19.3 + connector cho Kafka và JDBC/PostgreSQL (ADR-001).
FROM flink:1.19.3-scala_2.12-java17

ADD --chown=flink:flink https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.19/flink-sql-connector-kafka-3.3.0-1.19.jar /opt/flink/lib/
ADD --chown=flink:flink https://repo1.maven.org/maven2/org/apache/flink/flink-connector-jdbc/3.2.0-1.19/flink-connector-jdbc-3.2.0-1.19.jar /opt/flink/lib/
ADD --chown=flink:flink https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/flink/lib/

# Volume checkpoint mới được mount sẽ nhận owner của thư mục này.
RUN mkdir -p /flink-checkpoints && chown flink:flink /flink-checkpoints
