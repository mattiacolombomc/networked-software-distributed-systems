#!/bin/zsh
# Interactive Kafka console for the labs: topics, consumer groups, offsets, lag, messages.
# In a terminal: arrows to move, Enter to choose, q to go back. Needs the broker running.
# Optional argument: broker address (default localhost:9092).
set -e
# Kafka 4 clients need Java 17+. On this Mac the Homebrew JDK is too new for the project, so prefer Temurin 21.
T21=/Library/Java/JavaVirtualMachines/temurin-21.jdk/Contents/Home
[ -d "$T21" ] && export JAVA_HOME="$T21"
JAVA="${JAVA_HOME:+$JAVA_HOME/bin/}java"
JAVAC="${JAVA_HOME:+$JAVA_HOME/bin/}javac"
P="$(cd "$(dirname "$0")" && pwd)"
M="$HOME/.m2/repository"
jar() { find "$M/$1" -name "$2" -not -name '*-sources.jar' 2>/dev/null | sort | tail -1 }
CP="$(jar org/apache/kafka/kafka-clients 'kafka-clients-4.4.0.jar'):$(jar org/slf4j/slf4j-api 'slf4j-api-1.7.36.jar'):$(jar at/yawk/lz4 'lz4-java-*.jar'):$(jar com/github/luben/zstd-jni 'zstd-jni-*.jar'):$(jar org/xerial/snappy 'snappy-java-*.jar')"
if [ -z "$(jar org/apache/kafka/kafka-clients 'kafka-clients-4.4.0.jar')" ]; then
  echo "kafka-clients 4.4.0 not found in ~/.m2: run 'mvn compile' once in this folder." >&2
  exit 1
fi
OUT="$P/target/kafka-tui"
mkdir -p "$OUT"
# Compiled on its own, so it starts even when another file of the project does not compile
"$JAVAC" -nowarn -cp "$CP" -d "$OUT" "$P/src/main/java/it/polimi/nsds/kafka/admin/KafkaTui.java"
exec "$JAVA" -cp "$OUT:$CP" it.polimi.nsds.kafka.admin.KafkaTui "$@" 2>/dev/null
