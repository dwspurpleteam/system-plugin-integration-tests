#!/usr/bin/env bash
set -euo pipefail

PROFILE="${1:-smoke}"
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

if [[ "${PRODUCTION_LOAD_TEST_CONFIRM:-}" != "YES" ]]; then
  echo "Для запуска на production выполните: PRODUCTION_LOAD_TEST_CONFIRM=YES bash scripts/run-production.sh smoke" >&2
  exit 2
fi

case "$PROFILE" in
  smoke|load|burst|burst_20|soak|idempotency|out_of_order) ;;
  *) echo "Неизвестный профиль: $PROFILE" >&2; exit 2 ;;
esac

: "${PROD_CONTAINER_PREFIX:?Set PROD_CONTAINER_PREFIX to the Docker container prefix}"
: "${LIVEKIT_API_KEY:?Provide the StreamAPI webhook signing key}"
: "${LIVEKIT_API_SECRET:?Provide the StreamAPI webhook signing secret}"
export LIVEKIT_API_KEY LIVEKIT_API_SECRET

container_ids() {
  docker ps -q --filter "name=${PROD_CONTAINER_PREFIX}$1-"
}

mapfile -t manager_ids < <(container_ids pluginmanager)
mapfile -t attendance_ids < <(container_ids attendance)
mapfile -t streamapi_ids < <(container_ids streamapi)

if [[ "${#manager_ids[@]}" -ne 1 || "${#attendance_ids[@]}" -ne 1 || "${#streamapi_ids[@]}" -lt 1 ]]; then
  echo "Не нашёл ожидаемые production-контейнеры Plugin Manager, attendance и StreamAPI" >&2
  exit 2
fi

manager_id="${manager_ids[0]}"
attendance_id="${attendance_ids[0]}"
streamapi_id="${streamapi_ids[0]}"

for container_id in "$manager_id" "$attendance_id" "$streamapi_id"; do
  state="$(docker inspect --format '{{.State.Status}}' "$container_id")"
  health="$(docker inspect --format '{{if .State.Health}}{{.State.Health.Status}}{{else}}none{{end}}' "$container_id")"
  if [[ "$state" != "running" || ( "$health" != "healthy" && "$health" != "none" ) ]]; then
    echo "Сервис не готов: $(docker inspect --format '{{.Name}}' "$container_id") state=$state health=$health" >&2
    exit 2
  fi
done

case "$PROFILE" in
  smoke) minimum_memory_kb=524288 ;;
  idempotency|out_of_order) minimum_memory_kb=655360 ;;
  load) minimum_memory_kb=786432 ;;
  burst_20) minimum_memory_kb=786432 ;;
  soak) minimum_memory_kb=917504 ;;
  burst) minimum_memory_kb=1310720 ;;
esac
available_memory_kb="$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)"
if (( available_memory_kb < minimum_memory_kb )); then
  minimum_memory_mib=$((minimum_memory_kb / 1024))
  echo "Остановлено: профилю $PROFILE нужно не меньше ${minimum_memory_mib} MiB свободной памяти" >&2
  exit 2
fi

manager_ip="$(docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$manager_id")"
attendance_ip="$(docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$attendance_id")"
streamapi_ip="$(docker inspect --format '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' "$streamapi_id")"

if [[ -z "$manager_ip" || -z "$attendance_ip" || -z "$streamapi_ip" ]]; then
  echo "Не удалось определить адреса сервисов" >&2
  exit 2
fi

if ! curl --noproxy '*' --fail --silent --show-error --max-time 5 \
  "http://${manager_ip}:8080/v1/plugins/attendance/configuration" >/dev/null; then
  echo "Plugin Manager не прошёл проверку" >&2
  exit 2
fi
if ! curl --noproxy '*' --fail --silent --show-error --max-time 5 \
  "http://${attendance_ip}:8081/api/info" >/dev/null; then
  echo "Attendance не прошёл проверку" >&2
  exit 2
fi
stream_status="$(curl --noproxy '*' --silent --show-error --max-time 5 -o /dev/null -w '%{http_code}' \
  "http://${streamapi_ip}:19080/ready/events/stream")"
if [[ "$stream_status" != "204" ]]; then
  echo "StreamAPI не прошёл проверку: HTTP $stream_status" >&2
  exit 2
fi

export PLUGIN_MANAGER_URL="http://${manager_ip}:8080"
export PLUGIN_URL="http://${attendance_ip}:8081"
export STREAMAPI_WEBHOOK_URL="http://${streamapi_ip}:19080/webhooks/livekit"
export PLUGIN_ID="attendance"

echo "Production-проверки пройдены; профиль=$PROFILE, доступная память=${available_memory_kb} KiB"
set +e
cd "$ROOT"
PYTHONPATH="$ROOT/src" python3 -m integration_load \
  --config "$ROOT/config/scenario.json" \
  --profile "$PROFILE" \
  --env-file /dev/null
result=$?
set -e

unset LIVEKIT_API_KEY LIVEKIT_API_SECRET
echo "Состояние контейнеров после запуска:"
docker inspect --format '{{.Name}} running={{.State.Running}} restart={{.RestartCount}} oom={{.State.OOMKilled}}{{if .State.Health}} health={{.State.Health.Status}}{{end}}' \
  "$manager_id" "$attendance_id" "${streamapi_ids[@]}"
free -h
exit "$result"
