#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p out
javac -d out VirtualThreadBenchmark.java
java -cp out VirtualThreadBenchmark "$@"
