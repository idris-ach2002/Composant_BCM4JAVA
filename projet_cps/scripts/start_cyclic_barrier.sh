#!/bin/bash

JAVA_BIN="/usr/lib/jvm/java-8-openjdk-amd64/bin/java"
BASE_DIR="$(cd "$(dirname "$0")/.." && pwd)"
ROOT_DIR="$(cd "$BASE_DIR/.." && pwd)"

CP="$ROOT_DIR/bin:$ROOT_DIR/jing.jar:$ROOT_DIR/javassist.jar:$ROOT_DIR/commons-math3-3.6.1.jar"

export NO_AT_BRIDGE=1
export GTK_MODULES=""

"$JAVA_BIN" -ea -Xms2m -cp "$CP" \
  -Djavax.accessibility.assistive_technologies= \
  -Djava.security.manager \
  -Djava.security.policy="$BASE_DIR/policies/dcvm.policy" \
  fr.sorbonne_u.components.cvm.utils.DCVMCyclicBarrier \
  "$BASE_DIR/config/distributed-config.xml"