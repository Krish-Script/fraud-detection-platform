# Transaction gateway (replay and scorer), linux/amd64. Build from the REPOSITORY ROOT:
#   docker build -f services/transaction-gateway-java/Dockerfile -t fraud-gateway .
# The build stage runs the unit tests; a failing test fails the image build.
ARG BUILD_IMAGE=maven:3.9.16-eclipse-temurin-25
ARG RUNTIME_IMAGE=eclipse-temurin:25-jre

FROM ${BUILD_IMAGE} AS build
WORKDIR /src
COPY services/transaction-gateway-java/pom.xml ./
COPY services/transaction-gateway-java/src/ src/
RUN mvn -B -ntp clean package

FROM ${RUNTIME_IMAGE}
# Replay's default CSV paths are relative to the working directory: mount them under /app/data.
WORKDIR /app
COPY --from=build /src/target/transaction-gateway-java-0.1.0-SNAPSHOT.jar gateway.jar
USER 10001:10001
# Exec form, so SIGTERM reaches the JVM.
ENTRYPOINT ["java", "-jar", "/app/gateway.jar"]
