export N=3
export TOTAL_CYCLES=7
export BASE_PORT=9000
export BASE_URL_TEMPLATE="http://127.0.0.1:{port}"

for idx in $(seq 0 8); do
  port=$((9000 + idx))
  JOB_COMPLETION_INDEX=$idx UVICORN_PORT=$port \
    uvicorn app.pe:app --host 127.0.0.1 --port $port --log-level warning &
done
