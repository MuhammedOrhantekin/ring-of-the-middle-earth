# syntax=docker/dockerfile:1
# Multi-stage build for Topology 1 (Order Validation).
#
# Docker build context must be ring-of-the-middle-earth/kafka so that both
# schemas/ and streams/ are visible. See docker-compose.yml.

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY streams/pom.xml ./pom.xml
# Parent pom references both topologies; this image only ships one of them.
RUN sed -i '/<module>topology2<\/module>/d' pom.xml
COPY streams/topology1/pom.xml topology1/pom.xml
RUN mvn -B -pl topology1 -am dependency:go-offline || true
COPY streams/topology1/src topology1/src
# maven-resources in topology1/pom.xml reads ../../schemas relative to the
# module directory (/build/topology1) → resolves to /schemas. Mirror the
# original kafka/{streams,schemas} layout by placing schemas at the root.
COPY schemas /schemas
RUN mvn -B -pl topology1 -am package -DskipTests

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/topology1/target/topology1-order-validation.jar /app/topology1.jar
ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxRAMPercentage=70"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/topology1.jar"]
