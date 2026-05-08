#!/bin/bash

PROJECT_DIR="$(cd "$(dirname "$0")/.." && pwd)"

"$PROJECT_DIR/scripts/createTasks.sh" 5 \
  "cd \"$PROJECT_DIR\" && ./scripts/start_registery.sh" \
  "cd \"$PROJECT_DIR\" && ./scripts/start_cyclic_barrier.sh" \
  "cd \"$PROJECT_DIR\" && ./scripts/start-distributed-jvm.sh northjvm" \
  "cd \"$PROJECT_DIR\" && ./scripts/start-distributed-jvm.sh southjvm" \
  "cd \"$PROJECT_DIR\" && ./scripts/start-distributed-jvm.sh coastjvm"