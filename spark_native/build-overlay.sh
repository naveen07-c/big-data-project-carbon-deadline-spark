#!/usr/bin/env bash
# Build a driver-only overlay against the installed Spark 3.5.10 binaries.
set -euo pipefail
spark_dir=$(realpath -- "${1:?usage: build-overlay.sh SPARK_HOME OUTPUT_JAR}")
destination=$(realpath -m -- "${2:?usage: build-overlay.sh SPARK_HOME OUTPUT_JAR}")
script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
[[ -f "$spark_dir/jars/spark-core_2.12-3.5.10.jar" ]]
work=$(mktemp -d)
trap 'rm -rf -- "$work"' EXIT
for name in DAGScheduler DAGSchedulerEvent; do
    curl -fsSL "https://raw.githubusercontent.com/apache/spark/v3.5.10/core/src/main/scala/org/apache/spark/scheduler/$name.scala" -o "$work/$name.scala"
done
cd "$work"
sha256sum -c <<'SUMS'
925e7603eb6bb6786ac60d2417c4787b323ab77d9b01edf155b5ac286e76ae81  DAGScheduler.scala
624e78283278fa7c104180c9a12e8d7369e9d43ba633124dc402e9901df80136  DAGSchedulerEvent.scala
SUMS
patch -p1 < "$script_dir/spark-3.5.10.patch"
mkdir classes
"${JAVA_HOME:?Set JAVA_HOME}/bin/java" -Xmx850m -Dscala.usejavacp=true -cp "$spark_dir/jars/*" \
    scala.tools.nsc.Main -classpath "$spark_dir/jars/*" -d classes DAGScheduler.scala DAGSchedulerEvent.scala
"${JAVA_HOME}/bin/jar" --create --file "$destination" -C classes .
