#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TARGET_DIR="${PROJECT_DIR}/target"
JAR_NAME="flink-watermark-latency-1.0.0.jar"
JAR_PATH="${TARGET_DIR}/${JAR_NAME}"

if [[ ! -f "${JAR_PATH}" ]]; then
  echo "未找到 ${JAR_PATH}，请先执行：mvn -q -f \"${PROJECT_DIR}\" clean package -DskipTests"
  exit 1
fi

TS=$(date +%Y%m%d_%H%M%S)
OUT_BASE="${PROJECT_DIR}/outputs/${TS}_watermark_delay"
mkdir -p "${OUT_BASE}"

# 变量控制：仅改变watermarkDelayMs，保持其他参数不变
WATERMARK_DELAYS=(2000 5000 8000 12000)

echo "开始变量控制实验（仅改变watermarkDelayMs），输出目录：${OUT_BASE}"
for DELAY in "${WATERMARK_DELAYS[@]}"; do
  RUN_DIR="${OUT_BASE}/delay_${DELAY}"
  mkdir -p "${RUN_DIR}"
  echo "[RUN] watermarkDelayMs=${DELAY}"
  "${FLINK_HOME}/bin/flink" run \
    -c com.example.watermark.WatermarkLatencyAnalysisJob \
    "${JAR_PATH}" \
    --watermarkDelayMs "${DELAY}" \
    --windowType tumbling \
    --windowSizeMs 10000 \
    --eventsPerSecond 200 \
    --runDurationMs 60000 \
    --outputDir "file://${RUN_DIR}/window_results" \
    --lateOutputDir "file://${RUN_DIR}/late_events"
done

echo "变量控制实验完成，结果位于 ${OUT_BASE}"
