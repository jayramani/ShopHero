#!/usr/bin/env bash
set -euo pipefail

########################################
# 🔧 CONFIG – YOU FILL THESE IN ONCE
########################################

# Path to your Spring Boot order generator JAR (relative to repo root)
ORDER_GEN_JAR="OrderGenerator/target/order-generator-1.0-SNAPSHOT.jar"

# Path to your Flink job fat JAR
FLINK_JOB_JAR="FlinkJob/target/flink-job-1.0-SNAPSHOT.jar"

# Fully qualified main class for the Flink job
FLINK_MAIN_CLASS="com.shophero.flink.OrderGuardrailJob"

# Your docker-compose file
DOCKER_COMPOSE_FILE="docker-compose.yml"

# Kafka east PLAINTEXT port (from docker-compose)
KAFKA_EAST_HOST="localhost"
KAFKA_EAST_PORT_PLAINTEXT=29094

# Connect REST URL (connect-east)
CONNECT_URL="http://localhost:8083"

# Flink JobManager container name + host port
FLINK_JM_CONTAINER="flink-jobmanager"
FLINK_JM_PORT=8082   # host port mapped to 8081 in the container

# Directory containing connector JSONs
CONNECTORS_DIR="Platform/connect"

# ⚠️ Your existing ACL script
ACL_SCRIPT_PATH="Platform/kafka/acls.sh"

########################################
# Helper functions
########################################

wait_for_tcp() {
  local host="$1"
  local port="$2"
  local name="$3"

  echo "⏳ Waiting for $name at $host:$port ..."
  while ! (echo > /dev/tcp/"$host"/"$port") 2>/dev/null; do
    sleep 2
  done
  echo "✅ $name is up at $host:$port"
}

wait_for_http_200() {
  local url="$1"
  local name="$2"

  echo "⏳ Waiting for $name at $url ..."
  until curl -s -o /dev/null -w "%{http_code}" "$url" | grep -q "200"; do
    sleep 2
  done
  echo "✅ $name is ready at $url"
}

########################################
# 0. Sanity checks
########################################

if ! command -v docker >/dev/null 2>&1; then
  echo "❌ Docker is not installed or not in PATH."
  exit 1
fi

if ! command -v docker compose >/dev/null 2>&1 && ! command -v docker-compose >/dev/null 2>&1; then
  echo "❌ docker compose / docker-compose not found."
  exit 1
fi

if [ ! -f "$DOCKER_COMPOSE_FILE" ]; then
  echo "❌ $DOCKER_COMPOSE_FILE not found in $(pwd)"
  exit 1
fi

########################################
# 1. Build Java artifacts
########################################

echo "🔨 Building Java projects (OrderGenerator + Flink job) ..."

if [ -x "./mvnw" ]; then
  MVN_CMD="./mvnw"
else
  MVN_CMD="mvn"
fi

$MVN_CMD -q -DskipTests package

if [ ! -f "$ORDER_GEN_JAR" ]; then
  echo "❌ Order generator JAR not found at $ORDER_GEN_JAR"
  exit 1
fi

if [ ! -f "$FLINK_JOB_JAR" ]; then
  echo "❌ Flink job JAR not found at $FLINK_JOB_JAR"
  exit 1
fi

echo "✅ Java build done."

########################################
# 2. Bring up Docker infra
########################################

echo "🐳 Starting Docker infrastructure ..."

if command -v docker compose >/dev/null 2>&1; then
  docker compose -f "$DOCKER_COMPOSE_FILE" up -d
else
  docker-compose -f "$DOCKER_COMPOSE_FILE" up -d
fi

echo "✅ docker-compose up triggered."

########################################
# 3. Wait for core services
########################################

wait_for_tcp "$KAFKA_EAST_HOST" "$KAFKA_EAST_PORT_PLAINTEXT" "Kafka-east (PLAINTEXT)"
wait_for_http_200 "$CONNECT_URL/connectors" "Kafka Connect (east)"
wait_for_tcp "$KAFKA_EAST_HOST" "$FLINK_JM_PORT" "Flink JobManager Web UI"

########################################
# 4. Apply ACLs via your script
########################################

if [ -x "$ACL_SCRIPT_PATH" ]; then
  echo "🔐 Running ACL script: $ACL_SCRIPT_PATH ..."
  bash "$ACL_SCRIPT_PATH"
  echo "✅ ACL script completed."
else
  echo "⚠️ ACL script $ACL_SCRIPT_PATH not found or not executable – skipping ACLs."
fi

########################################
# 5. Register Kafka Connect connectors
########################################

if [ -d "$CONNECTORS_DIR" ]; then
  echo "🔌 Registering Kafka Connect connectors from $CONNECTORS_DIR ..."
  for file in "$CONNECTORS_DIR"/*.json; do
    [ -e "$file" ] || continue
    name=$(basename "$file")
    echo "  → Registering connector from $name"
    http_code=$(curl -s -o /tmp/conn_resp -w "%{http_code}" \
      -X POST "$CONNECT_URL/connectors" \
      -H "Content-Type: application/json" \
      --data @"$file" || true)

    if [ "$http_code" = "201" ] || [ "$http_code" = "200" ]; then
      echo "    ✅ Created connector $name"
    elif [ "$http_code" = "409" ]; then
      echo "    ⚠️ Connector already exists, skipping: $name"
    else
      echo "    ⚠️ HTTP $http_code when creating $name (see /tmp/conn_resp)"
    fi
  done
else
  echo "⚠️ CONNECTORS_DIR $CONNECTORS_DIR does not exist – skipping connector registration."
fi

########################################
# 6. Copy & run Flink job
########################################

echo "🚀 Deploying Flink job to JobManager container ($FLINK_JM_CONTAINER) ..."

docker cp "$FLINK_JOB_JAR" "$FLINK_JM_CONTAINER:/opt/flink/usrlib/flink-job.jar"

# Optional: list existing jobs
docker exec -it "$FLINK_JM_CONTAINER" flink list || true

# Submit job in detached mode
docker exec -it "$FLINK_JM_CONTAINER" flink run -d \
  -c "$FLINK_MAIN_CLASS" \
  /opt/flink/usrlib/flink-job.jar

echo "✅ Flink job submitted."

########################################
# 7. Start Spring Boot order generator
########################################

echo "☕ Starting Spring Boot order generator app from $ORDER_GEN_JAR ..."
nohup java -jar "$ORDER_GEN_JAR" > order-generator.log 2>&1 &

echo "✅ Order generator started (logs: order-generator.log)"

########################################
# DONE
########################################

cat <<EOF

🎉 Demo environment is up!

Now you can:
  1. Open Control Center:  http://localhost:9021
  2. Open Flink UI:        http://localhost:$FLINK_JM_PORT
  3. Open MinIO console:   http://localhost:9001  (minioadmin / minioadmin123)
  4. Use Postman to send orders to your Spring Boot API endpoint.
  5. Verify:
       - 'orders' & 'enriched-orders' on Kafka-east
       - mirrored topics on Kafka-west (via MM2)
       - files in MinIO bucket

To stop everything:
  • Stop the Spring Boot app (java process)
  • Run: docker compose down   (or docker-compose down)

EOF
