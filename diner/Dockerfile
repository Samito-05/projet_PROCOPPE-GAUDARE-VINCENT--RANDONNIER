# One Dockerfile for the three services: docker build --build-arg MODULE=philosopher-service -t philosopher-service .
# Stage 1 builds from source (reproducible: nothing depends on the developer's machine), stage 2 only ships the JRE + jar.
FROM eclipse-temurin:21-jdk AS build
ARG MODULE
WORKDIR /src
COPY . .
RUN --mount=type=cache,target=/root/.m2 ./mvnw -B -q -pl ${MODULE} -am package -DskipTests

FROM eclipse-temurin:21-jre
ARG MODULE
RUN apt-get update && apt-get install -y --no-install-recommends curl && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 diner
USER diner
WORKDIR /app
COPY --from=build /src/${MODULE}/target/${MODULE}-1.0.0-exec.jar /app/app.jar
ENV JAVA_TOOL_OPTIONS="-XX:MaxRAMPercentage=75"
EXPOSE 8080
ENTRYPOINT ["java", "-jar", "/app/app.jar"]
