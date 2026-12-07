# syntax=docker/dockerfile:1
# Stage 1: build the fat jar with Maven (dependencies cached between builds).
FROM maven:3.9-eclipse-temurin-21 AS build
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 mvn -B -q -pl exchange-app -am package -DskipTests

# Stage 2: just a JRE and the jar. Runs as an unprivileged user; state lives in the /data volume.
FROM eclipse-temurin:21-jre
RUN groupadd --system exchange && useradd --system --gid exchange --home /app exchange \
 && mkdir -p /data && chown exchange:exchange /data
COPY --from=build /src/exchange-app/target/exchange.jar /app/exchange.jar
USER exchange
WORKDIR /app
VOLUME /data
ENV EXCHANGE_DATA_DIR=/data \
    JAVA_OPTS="-Xms1g -Xmx1g -XX:+UseZGC -XX:+ZGenerational -XX:+AlwaysPreTouch -XX:+ExitOnOutOfMemoryError"
EXPOSE 8080 9001
# exec: java becomes PID 1 and receives SIGTERM from `docker stop` -> shutdown hook -> final snapshot.
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/exchange.jar"]
