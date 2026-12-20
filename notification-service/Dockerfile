# ---- Build stage ----
FROM eclipse-temurin:21-jdk-alpine AS builder

# Install Maven
RUN apk add --no-cache curl && \
    curl -fsSL https://archive.apache.org/dist/maven/maven-3/3.9.9/binaries/apache-maven-3.9.9-bin.tar.gz \
         | tar xz -C /opt && \
    ln -s /opt/apache-maven-3.9.9/bin/mvn /usr/local/bin/mvn

WORKDIR /workspace

# Copy parent POM and all module POMs first (maximises layer caching)
COPY pom.xml .
COPY event-contracts/pom.xml event-contracts/pom.xml
COPY order-service/pom.xml order-service/pom.xml
COPY inventory-service/pom.xml inventory-service/pom.xml
COPY notification-service/pom.xml notification-service/pom.xml

# Download dependencies (layer is reused when only source changes)
RUN mvn dependency:go-offline -pl notification-service -am -q || true

# Copy source
COPY event-contracts/src event-contracts/src
COPY notification-service/src notification-service/src

# Build
RUN mvn package -pl notification-service -am -DskipTests -q

# ---- Runtime stage ----
FROM eclipse-temurin:21-jre-alpine

RUN addgroup -S appgroup && adduser -S appuser -G appgroup

WORKDIR /app
COPY --from=builder /workspace/notification-service/target/notification-service-1.0.0-SNAPSHOT.jar app.jar
RUN chown appuser:appgroup app.jar

USER appuser

EXPOSE 8083

HEALTHCHECK --interval=10s --timeout=5s --retries=10 \
  CMD wget -qO- http://localhost:8083/actuator/health || exit 1

ENTRYPOINT ["java", "-jar", "app.jar"]
