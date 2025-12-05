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
OUT_BASE="${PROJECT_DIR}/outputs/${TS}_window_type"
mkdir -p "${OUT_BASE}"

# 窗口类型对比：分别在滚动与滑动窗口下运行
WINDOW_TYPES=(tumbling sliding)

echo "开始窗口类型对比实验，输出目录：${OUT_BASE}"
for WINDOW_TYPE in "${WINDOW_TYPES[@]}"; do
  RUN_DIR="${OUT_BASE}/${WINDOW_TYPE}"
  mkdir -p "${RUN_DIR}"
  echo "[RUN] windowType=${WINDOW_TYPE}"
  
  # 滑动窗口需要额外设置滑动步长
  WINDOW_ARGS="--windowType ${WINDOW_TYPE} --windowSizeMs 10000"
  if [[ "${WINDOW_TYPE}" == "sliding" ]]; then
    WINDOW_ARGS="${WINDOW_ARGS} --slideSizeMs 5000"
  fi
  
  "${FLINK_HOME}/bin/flink" run \
    -c com.example.watermark.WatermarkLatencyAnalysisJob \
    "${JAR_PATH}" \
    --watermarkDelayMs 8000 \
    ${WINDOW_ARGS} \
    --eventsPerSecond 200 \
    --runDurationMs 60000 \
    --outputDir "file://${RUN_DIR}/window_results" \
    --lateOutputDir "file://${RUN_DIR}/late_events"
done

echo "窗口类型对比实验完成，结果位于 ${OUT_BASE}"
