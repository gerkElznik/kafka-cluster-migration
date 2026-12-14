# Kafka 2.8 predates the official apache/kafka image, which exists only for
# Kafka 3.7.0 and later. So this starts from a plain JDK image: azul-zulu, the
# Docker Official Image for Azul Zulu builds of OpenJDK. It has no Ubuntu
# variant, hence Debian.
#
# Kafka 2.8 is documented as supporting Java up to 11:
# https://kafka.apache.org/28/documentation.html#java
FROM azul-zulu:11.92-11.0.33.1-jdk-debian13@sha256:addc2f0d3bea5e908cda603b3bbd7736ede8b4404b806f7897887dba5461ee65

ENV KAFKA_USER=kafka \
    KAFKA_DATA_DIR=/var/lib/kafka/data \
    KAFKA_HOME=/opt/kafka \
    PATH=$PATH:/opt/kafka/bin \
    VERSIONS_KAFKA=2.8.2 \
    DIST=kafka_2.12-2.8.2

# curl downloads Kafka below. The other two packages are absent from the slim
# Debian base:
# - procps, for `ps`, which kafka-server-stop.sh needs and which is handy when
#   debugging in a container.
# - the en_US.UTF-8 locale, so that the JVM's default locale is en_US.
RUN apt-get update \
    && apt-get -y install --no-install-recommends curl procps locales \
    && localedef -i en_US -c -f UTF-8 -A /usr/share/locale/locale.alias en_US.UTF-8 \
    && rm -rf /var/lib/apt/lists/*
ENV LANG=en_US.UTF-8

RUN set -x \
    && curl -sSfL "https://archive.apache.org/dist/kafka/${VERSIONS_KAFKA}/${DIST}.tgz" \
    | tar xz -C /opt

COPY log4j.properties /opt/${DIST}/config/

RUN set -x \
    && ln -s /opt/${DIST} $KAFKA_HOME \
    && useradd $KAFKA_USER \
    && [ `id -u $KAFKA_USER` -eq 1000 ] \
    && [ `id -g $KAFKA_USER` -eq 1000 ] \
    && mkdir -p $KAFKA_DATA_DIR \
    && chown -R "$KAFKA_USER:$KAFKA_USER" /opt/${DIST} \
    && chown -R "$KAFKA_USER:$KAFKA_USER" $KAFKA_DATA_DIR
