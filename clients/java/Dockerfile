# Build with Maven, then bake into a JRE-only runtime image.
FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /src
COPY pom.xml ./
RUN mvn -B -q -o dependency:go-offline 2>/dev/null; true
COPY src ./src
RUN mvn -B -q package -DskipTests

FROM eclipse-temurin:17-jre-jammy
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /src/target/java-client.jar /app/java-client.jar
ENV JAVA_OPTS="-XX:MaxRAMPercentage=75"
EXPOSE 8090
CMD ["sh", "-c", "exec java $JAVA_OPTS -jar /app/java-client.jar"]
