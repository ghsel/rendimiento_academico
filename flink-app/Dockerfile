# Imagen multi-etapa: compila el Job de Flink y lo coloca en la imagen de ejecución.
FROM maven:3.9.9-eclipse-temurin-17 AS builder

WORKDIR /build
COPY pom.xml .
RUN mvn -B -q dependency:go-offline

COPY src ./src
RUN mvn -B -q clean package -DskipTests

FROM flink:1.20.3-java17

COPY --from=builder /build/target/rendimiento-academico-flink-1.0.0.jar \
    /opt/flink/usrlib/rendimiento-academico-flink-1.0.0.jar
