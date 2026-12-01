#!/usr/bin/env bash
# Build the team's Flink job (pgval/app/job) -> pgval/app/target/job.jar.
# Maven runs in Docker, so only Docker is needed on the host.
set -euo pipefail

JOB=$(cd "$(dirname "$0")" && pwd)
OUT=$(cd "$JOB/.." && pwd)/target
case ${1:-sst} in
  sst) artifact=job.jar ;;
  http) artifact=kt2-http.jar ;;
  *) echo "usage: $0 [sst|http]" >&2; exit 2 ;;
esac

mkdir -p "$OUT"
docker run --rm \
  -e "ARTIFACT=$artifact" \
  -v "$JOB:/src:ro" \
  -v p08-m2:/root/.m2 \
  -v "$OUT:/out" \
  maven:3.9.6-eclipse-temurin-11 \
  bash -c '
    set -e
    cp -r /src /tmp/job
    mvn -q -B -f /tmp/job/pom.xml package
    cp /tmp/job/target/p08-job-0.1.jar "/out/$ARTIFACT"
    chown '"$(id -u):$(id -g)"' "/out/$ARTIFACT"
  '
sha256sum "$OUT/$artifact"
