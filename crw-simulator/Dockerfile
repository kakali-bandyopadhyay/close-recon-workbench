FROM maven:3.9.11-eclipse-temurin-25 AS build
WORKDIR /workspace
COPY . .
RUN ./mvnw -B -pl crw-simulator -am package -DskipTests
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /workspace/crw-simulator/target/crw-simulator-0.1.0-SNAPSHOT-exec.jar app.jar
COPY config /app/config
ENTRYPOINT ["java","-jar","/app/app.jar"]
