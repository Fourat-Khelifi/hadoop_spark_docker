FROM ubuntu:22.04

# ── Variables de version ──────────────────────────────────────────
ARG HADOOP_VERSION=3.3.6
ARG SPARK_VERSION=3.5.3
ARG SPARK_HADOOP=3

ENV HADOOP_VERSION=${HADOOP_VERSION}
ENV SPARK_VERSION=${SPARK_VERSION}
ENV JAVA_HOME=/usr/lib/jvm/java-11-openjdk-amd64
ENV HADOOP_HOME=/opt/hadoop
ENV SPARK_HOME=/opt/spark
ENV PATH=$PATH:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$SPARK_HOME/bin:$SPARK_HOME/sbin
ENV HADOOP_CONF_DIR=$HADOOP_HOME/etc/hadoop
ENV JAVA_LIBRARY_PATH=$HADOOP_HOME/lib/native

# ── Dépendances système ───────────────────────────────────────────
RUN apt-get update && apt-get install -y \
    openjdk-11-jdk \
    wget curl ssh rsync python3 python3-pip \
    net-tools procps vim \
    && rm -rf /var/lib/apt/lists/*

# ── Téléchargement et installation de Hadoop ─────────────────────
RUN wget -q https://downloads.apache.org/hadoop/common/hadoop-${HADOOP_VERSION}/hadoop-${HADOOP_VERSION}.tar.gz \
    && tar -xzf hadoop-${HADOOP_VERSION}.tar.gz -C /opt/ \
    && mv /opt/hadoop-${HADOOP_VERSION} ${HADOOP_HOME} \
    && rm hadoop-${HADOOP_VERSION}.tar.gz

# ── Téléchargement et installation de Spark ──────────────────────
RUN wget -q https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP}.tgz \
    && tar -xzf spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP}.tgz -C /opt/ \
    && mv /opt/spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP} ${SPARK_HOME} \
    && rm spark-${SPARK_VERSION}-bin-hadoop${SPARK_HADOOP}.tgz

# ── Copie des fichiers de configuration ──────────────────────────
COPY config/core-site.xml     $HADOOP_CONF_DIR/core-site.xml
COPY config/hdfs-site.xml     $HADOOP_CONF_DIR/hdfs-site.xml
COPY config/yarn-site.xml     $HADOOP_CONF_DIR/yarn-site.xml
COPY config/mapred-site.xml   $HADOOP_CONF_DIR/mapred-site.xml
COPY config/hadoop-env.sh     $HADOOP_CONF_DIR/hadoop-env.sh

# ── Créer les répertoires HDFS ────────────────────────────────────
RUN mkdir -p /hadoop/dfs/name /hadoop/dfs/data /opt/hadoop/logs

# ── SSH sans mot de passe (requis par Hadoop) ─────────────────────
RUN ssh-keygen -t rsa -P '' -f ~/.ssh/id_rsa \
    && cat ~/.ssh/id_rsa.pub >> ~/.ssh/authorized_keys \
    && chmod 600 ~/.ssh/authorized_keys

COPY scripts/entrypoint.sh /entrypoint.sh
RUN chmod +x /entrypoint.sh

ENTRYPOINT ["/entrypoint.sh"]