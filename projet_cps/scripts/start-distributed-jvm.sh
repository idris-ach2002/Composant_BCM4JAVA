#!/bin/bash

if [ -z "$1" ]; then
  echo "usage: $0 <northjvm|southjvm|coastjvm>"
  exit 1
fi

JAVA_BIN="/usr/lib/jvm/java-8-openjdk-amd64/bin/java"
BASE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
ROOT_DIR="$(cd "$BASE_DIR/.." && pwd)"

CP="$ROOT_DIR/bin:$ROOT_DIR/jing.jar:$ROOT_DIR/javassist.jar:$ROOT_DIR/commons-math3-3.6.1.jar"

export NO_AT_BRIDGE=1
export GTK_MODULES=""

"$JAVA_BIN" -ea -cp "$CP" \
  -Djavax.accessibility.assistive_technologies= \
  -Djava.security.manager \
  -Djava.security.policy="$BASE_DIR/policies/dcvm.policy" \
  fr.sorbonne_u.cps.pubsub.deployment.DistributedCVM \
  "$1" "$BASE_DIR/config/distributed-config.xml"