#!/usr/bin/env bash
set -euo pipefail
project_dir="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$project_dir"
export JAVA_HOME="${JAVA_HOME:-/usr/lib/jvm/java-21-openjdk-amd64}"
export PATH="$JAVA_HOME/bin:$PATH"
: "${MYSQL_PASSWORD:?Export the lab MYSQL_PASSWORD before starting}"
maven_bin="${MAVEN_BIN:-mvn}"
maven_settings="${MAVEN_SETTINGS:-$project_dir/scripts/maven-settings.xml}"
maven_repo="${MAVEN_LOCAL_REPO:-/tmp/ik-dish-sync-maven}"
"$maven_bin" -B -s "$maven_settings" -gs "$maven_settings" \
  "-Dmaven.repo.local=$maven_repo" package
exec "$JAVA_HOME/bin/java" -Xms128m -Xmx384m -jar target/app.jar "$@"
