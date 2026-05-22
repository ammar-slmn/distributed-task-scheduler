FROM maven:3.9.9-eclipse-temurin-21-noble AS build

WORKDIR /workspace

COPY pom.xml pom.xml
COPY common/pom.xml common/pom.xml
COPY test-support/pom.xml test-support/pom.xml
COPY infra/pom.xml infra/pom.xml
COPY api/pom.xml api/pom.xml
COPY scheduler/pom.xml scheduler/pom.xml
COPY worker/pom.xml worker/pom.xml

RUN mvn -B -pl api -am dependency:go-offline

COPY common/src common/src
COPY infra/db/queries infra/db/queries
COPY api/src api/src

RUN mvn -B -pl api -am package -Dmaven.test.skip=true && \
    cp /workspace/api/target/api-*.jar /workspace/api/target/app.jar

FROM eclipse-temurin:21-jre-noble

WORKDIR /app

RUN useradd --create-home --shell /bin/bash appuser

COPY --from=build --chown=appuser:appuser /workspace/api/target/app.jar app.jar

USER appuser

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
