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
OUT_BASE="${PROJECT_DIR}/outputs/${TS}_allowed_lateness"
mkdir -p "${OUT_BASE}"

# 允许迟到设置：调整allowedLatenessMs观察迟到事件"被补救"的比例变化
ALLOWED_LATENESSES=(0 2000 5000 10000)

echo "开始允许迟到设置实验，输出目录：${OUT_BASE}"
for LATENESS in "${ALLOWED_LATENESSES[@]}"; do
  RUN_DIR="${OUT_BASE}/late_${LATENESS}"
  mkdir -p "${RUN_DIR}"
  echo "[RUN] allowedLatenessMs=${LATENESS}"
  "${FLINK_HOME}/bin/flink" run \
    -c com.example.watermark.WatermarkLatencyAnalysisJob \
    "${JAR_PATH}" \
    --watermarkDelayMs 8000 \
    --windowType tumbling \
    --windowSizeMs 10000 \
    --allowedLatenessMs "${LATENESS}" \
    --eventsPerSecond 200 \
    --runDurationMs 60000 \
    --outputDir "file://${RUN_DIR}/window_results" \
    --lateOutputDir "file://${RUN_DIR}/late_events"
done

echo "允许迟到设置实验完成，结果位于 ${OUT_BASE}"
