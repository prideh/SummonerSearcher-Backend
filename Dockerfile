# --- Stage 1: Build ---
FROM eclipse-temurin:21-jdk-alpine AS build
WORKDIR /app

# Copy Gradle wrapper and config first (Caching layer)
COPY gradlew .
COPY gradle gradle
COPY build.gradle.kts .
COPY settings.gradle.kts .

# Grant execution rights
RUN chmod +x ./gradlew

# Download dependencies without building (optimizes re-builds)
# Note: "clean" isn't needed here, just grab deps
RUN ./gradlew dependencies --no-daemon

# Now copy the source code
COPY src src

# Build the application (skip tests to save deployment minutes)
RUN ./gradlew bootJar --no-daemon -x test

# --- Stage 2: Run ---
FROM eclipse-temurin:21-jre-alpine
WORKDIR /app

# Create a non-root user (Security Best Practice)
RUN addgroup -S spring && adduser -S spring -G spring
USER spring:spring

# Copy jar from build stage
COPY --from=build /app/build/libs/*.jar app.jar

EXPOSE 8080

# Liveness: a plain HTTP GET through the full Tomcat request path (no DB). A dead Acceptor or exhausted worker pool
# makes it time out; after 4 misses (~1 min) the container is "unhealthy" and the autoheal sidecar restarts it
# (deploy/compose.prod.yml). start-period matches BOOT_TIMEOUT_SECONDS in deploy/service.conf.
HEALTHCHECK --interval=15s --timeout=5s --start-period=240s --retries=4 \
  CMD wget -q -O /dev/null -T 4 http://127.0.0.1:8080/api/health/live || exit 1

# Heap: 50% of the container limit (1536 MiB in production -> 768 MiB heap), leaving the rest for metaspace
# (<=128m), code cache (32m), direct memory (32m), thread stacks and GC/native overhead.
# -XX:+ExitOnOutOfMemoryError: an OutOfMemoryError can kill arbitrary threads (on Dec 23 it killed the Tomcat
# Acceptor and left a running but deaf process); exiting instead lets `restart: unless-stopped` bring up a clean JVM.
ENTRYPOINT ["java", "-XX:TieredStopAtLevel=1", "-XX:+UseSerialGC", "-Xms32m", "-XX:MaxRAMPercentage=50.0", "-XX:+ExitOnOutOfMemoryError", "-XX:MinHeapFreeRatio=10", "-XX:MaxHeapFreeRatio=25", "-XX:-ShrinkHeapInSteps", "-XX:MaxMetaspaceSize=128m", "-XX:ReservedCodeCacheSize=32m", "-XX:CICompilerCount=2", "-XX:MaxDirectMemorySize=32m", "-Dio.netty.noPreferDirect=true", "-Dio.netty.maxDirectMemory=0", "-Djdk.nio.maxCachedBufferSize=32768", "-Xss384k", "-jar", "app.jar"]