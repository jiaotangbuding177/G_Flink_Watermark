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
OUT_BASE="${PROJECT_DIR}/outputs/${TS}_out_of_order"
mkdir -p "${OUT_BASE}"

# 乱序强度调整：通过不同参数组合模拟不同乱序场景
# 定义不同的乱序参数组合
OUT_OF_ORDER_CONFIGS=(
  "low:1000:0.05:3000"      # 低乱序：最大乱序1秒，5%事件迟到，严重迟到上限3秒
  "medium:3000:0.10:5000"   # 中乱序：最大乱序3秒，10%事件迟到，严重迟到上限5秒
  "high:5000:0.20:8000"     # 高乱序：最大乱序5秒，20%事件迟到，严重迟到上限8秒
  "severe:8000:0.30:12000"  # 严重乱序：最大乱序8秒，30%事件迟到，严重迟到上限12秒
)

echo "开始乱序强度调整实验，输出目录：${OUT_BASE}"
for CONFIG in "${OUT_OF_ORDER_CONFIGS[@]}"; do
  # 解析配置
  IFS=":" read -r NAME MAX_OOO FRACTION SEVERE_LATE <<< "${CONFIG}"
  RUN_DIR="${OUT_BASE}/${NAME}"
  mkdir -p "${RUN_DIR}"
  echo "[RUN] maxOutOfOrdernessMs=${MAX_OOO}, lateEventFraction=${FRACTION}, severeLatenessUpperBoundMs=${SEVERE_LATE}"
  
  "${FLINK_HOME}/bin/flink" run \
    -c com.example.watermark.WatermarkLatencyAnalysisJob \
    "${JAR_PATH}" \
    --watermarkDelayMs 8000 \
    --windowType tumbling \
    --windowSizeMs 10000 \
    --maxOutOfOrdernessMs "${MAX_OOO}" \
    --lateEventFraction "${FRACTION}" \
    --severeLatenessUpperBoundMs "${SEVERE_LATE}" \
    --eventsPerSecond 200 \
    --runDurationMs 60000 \
    --outputDir "file://${RUN_DIR}/window_results" \
    --lateOutputDir "file://${RUN_DIR}/late_events"
done

echo "乱序强度调整实验完成，结果位于 ${OUT_BASE}"
