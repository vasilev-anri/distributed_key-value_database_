#!/usr/bin/env sh
set -eu
cd "$(dirname "$0")"
if [ ! -f build/libs/kv-console.jar ]; then
    echo "Building KV Console. The first build needs internet access and JDK 17 or newer."
    sh ./gradlew fatJar
fi
exec java -jar build/libs/kv-console.jar "$@"
