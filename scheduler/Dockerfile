# Stage 1: Build
FROM maven:3.9.9-eclipse-temurin-17-noble AS build

WORKDIR /workspace

# Copy only pom files first for dependency resolution
COPY pom.xml pom.xml
COPY common/pom.xml common/pom.xml
COPY api/pom.xml api/pom.xml
COPY scheduler/pom.xml scheduler/pom.xml
COPY worker/pom.xml worker/pom.xml

# Resolve dependencies (this layer caches well)
RUN mvn -B dependency:go-offline -pl common -am

# Copy source for common + scheduler (what we actually need)
COPY common/src common/src
COPY scheduler/src scheduler/src

# Build scheduler (includes common as dependency)
RUN mvn -B -pl scheduler -am package -DskipTests

# Stage 2: Runtime
FROM eclipse-temurin:17-jre-noble

WORKDIR /app

# Create non-root user
RUN groupadd --gid 1000 appgroup && \
    useradd --uid 1000 --gid appgroup --shell /bin/bash --create-home appuser

# Copy jar from build stage
COPY --from=build /workspace/scheduler/target/scheduler-0.1.0-SNAPSHOT.jar app.jar

# Fix ownership
RUN chown -R appuser:appgroup /app

# Switch to non-root user
USER appuser

ENTRYPOINT ["java", "-jar", "/app/app.jar"]
