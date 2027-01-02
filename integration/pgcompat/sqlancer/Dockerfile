# Zero-patch upstream SQLancer container targeting PostgreSQL wire protocol.
# Pinned to unmodified upstream github.com/sqlancer/sqlancer v2.0.0 commit.
FROM maven:3.9-eclipse-temurin-17 AS builder

ARG SQLANCER_REF=a513c87781ed879e5aae6bc78f8b6c6056bd7a99

RUN apt-get update && apt-get install -y --no-install-recommends git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
RUN git init sqlancer \
    && cd sqlancer \
    && git remote add origin https://github.com/sqlancer/sqlancer.git \
    && git fetch --depth 1 origin "${SQLANCER_REF}" \
    && git checkout FETCH_HEAD \
    && mvn package -DskipTests -B

FROM eclipse-temurin:17-jre

WORKDIR /opt/sqlancer
COPY --from=builder /src/sqlancer/target/sqlancer-*.jar /opt/sqlancer/sqlancer.jar

ENTRYPOINT ["java", "-jar", "/opt/sqlancer/sqlancer.jar"]
