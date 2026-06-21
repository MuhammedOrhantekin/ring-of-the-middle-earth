# syntax=docker/dockerfile:1
# Multi-stage build for Topology 2 (Route Risk Enrichment).
# Docker build context must be ring-of-the-middle-earth/kafka.

FROM maven:3.9-eclipse-temurin-17 AS build
WORKDIR /build
COPY streams/pom.xml ./pom.xml
# Parent pom references both topologies; this image only ships one of them.
RUN sed -i '/<module>topology1<\/module>/d' pom.xml
COPY streams/topology2/pom.xml topology2/pom.xml
RUN mvn -B -pl topology2 -am dependency:go-offline || true
COPY streams/topology2/src topology2/src
# topology2/pom.xml resource directory ../../schemas → resolves to /schemas.
COPY schemas /schemas
RUN mvn -B -pl topology2 -am package -DskipTests

FROM eclipse-temurin:17-jre
WORKDIR /app
COPY --from=build /build/topology2/target/topology2-route-risk.jar /app/topology2.jar
ENV JAVA_OPTS="-XX:+UseG1GC -XX:MaxRAMPercentage=70"
ENTRYPOINT ["sh", "-c", "exec java $JAVA_OPTS -jar /app/topology2.jar"]
