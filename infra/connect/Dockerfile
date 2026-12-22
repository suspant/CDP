ARG REGISTRY=docker.io
FROM ${REGISTRY}/apache/kafka:3.9.1
ARG DEBEZIUM=3.2.7.Final
ARG OJDBC=23.6.0.24.10
USER root
ADD https://repo1.maven.org/maven2/io/debezium/debezium-connector-oracle/${DEBEZIUM}/debezium-connector-oracle-${DEBEZIUM}-plugin.tar.gz /tmp/debezium.tar.gz
RUN mkdir -p /opt/plugins && tar -xzf /tmp/debezium.tar.gz -C /opt/plugins && rm /tmp/debezium.tar.gz \
 && rm -f /opt/plugins/debezium-connector-oracle/ojdbc*.jar
ADD --chmod=644 https://repo1.maven.org/maven2/com/oracle/database/jdbc/ojdbc11/${OJDBC}/ojdbc11-${OJDBC}.jar /opt/plugins/debezium-connector-oracle/
COPY --chmod=644 connect.properties /opt/connect.properties
USER appuser
CMD ["/opt/kafka/bin/connect-distributed.sh", "/opt/connect.properties"]
