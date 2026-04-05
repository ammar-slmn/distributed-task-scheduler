# Stage 1: Build
FROM maven:3.9.9-eclipse-temurin-17-noble AS build

WORKDIR /workspace

# Copy only pom files first for dependency resolution
COPY pom.xml pom.xml
COPY common/pom.xml common/pom.xml
COPY test-support/pom.xml test-support/pom.xml
COPY infra/pom.xml infra/pom.xml
COPY api/pom.xml api/pom.xml
COPY scheduler/pom.xml scheduler/pom.xml
COPY worker/pom.xml worker/pom.xml

# Resolve dependencies (this layer caches well)
RUN mvn -B -pl worker -am dependency:go-offline

# Copy source for common + worker plus shared SQL resources
COPY common/src common/src
COPY infra/db/queries infra/db/queries
COPY worker/src worker/src

# Build worker (includes common as dependency)
RUN mvn -B -pl worker -am package -Dmaven.test.skip=true && \
    cp /workspace/worker/target/worker-*.jar /workspace/worker/target/app.jar

# Stage 2: Runtime
FROM eclipse-temurin:17-jre-noble

WORKDIR /app

# Create non-root user
RUN useradd --create-home --shell /bin/bash appuser

# Copy jar from build stage
COPY --from=build --chown=appuser:appuser /workspace/worker/target/app.jar app.jar

# Switch to non-root user
USER appuser

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
