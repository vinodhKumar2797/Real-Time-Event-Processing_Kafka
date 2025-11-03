FROM openjdk:17-jdk-slim

WORKDIR /app

COPY pom.xml .
COPY src ./src

RUN apt-get update && apt-get install -y maven && \
    mvn clean package -DskipTests && \
    apt-get remove -y maven && \
    rm -rf /var/lib/apt/lists/*

EXPOSE 8082

ENTRYPOINT ["java", "-jar", "target/consumer-service-1.0.0.jar"]

