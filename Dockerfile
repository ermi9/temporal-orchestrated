# The orchestrator, built from source, so it needs nothing but Docker to build.
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml .
RUN mvn -q dependency:go-offline
COPY src src
RUN mvn -q package -DskipTests

FROM eclipse-temurin:17-jre
WORKDIR /app
RUN useradd --system --home /app orchestrator && mkdir -p /timings && chown orchestrator /timings
COPY --from=build /src/target/orchestrator.jar orchestrator.jar
USER orchestrator
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "orchestrator.jar"]
