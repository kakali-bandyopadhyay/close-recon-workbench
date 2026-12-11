FROM maven:3.9.11-eclipse-temurin-25 AS build
WORKDIR /workspace
COPY . .
RUN ./mvnw -B -pl crw-service -am package -DskipTests
FROM eclipse-temurin:25-jre
WORKDIR /app
COPY --from=build /workspace/crw-service/target/crw-service-0.1.0-SNAPSHOT.jar app.jar
EXPOSE 8080
ENTRYPOINT ["java","-jar","/app/app.jar"]
