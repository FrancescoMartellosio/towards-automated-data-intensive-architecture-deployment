#!/bin/bash
# Regenerate ANTLR parser from grammar.
# Run from the project root: ./regenerate.sh
# Requires antlr-4.13.1-complete.jar in the project root.
set -e

JAR="antlr-4.13.1-complete.jar"

if [ ! -f "$JAR" ]; then
  echo "ERROR: $JAR not found in project root."
  echo "Download it from https://www.antlr.org/download/$JAR"
  exit 1
fi

cd grammar
java -jar "../$JAR" \
  -Dlanguage=Python3 \
  -visitor \
  -listener \
  -o ../generated/ \
  Dataflow.g4
cd ..

echo "Generated files written to generated/"
