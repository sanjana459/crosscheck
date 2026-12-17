# source scripts/env.sh  -- puts the project-local JDK, Kafka and venv on PATH
CC_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export JAVA_HOME="$CC_ROOT/.tools/jdk/Contents/Home"
export KAFKA_HOME="$CC_ROOT/.tools/kafka"
export PATH="$CC_ROOT/.venv/bin:$JAVA_HOME/bin:$PATH"
export PYSPARK_PYTHON="$CC_ROOT/.venv/bin/python"
export PYTHONPATH="$CC_ROOT"
