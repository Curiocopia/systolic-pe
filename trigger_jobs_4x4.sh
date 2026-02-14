export N=4
export TOTAL_CYCLES=10
export BASE_PORT=9000
export BASE_URL_TEMPLATE="http://127.0.0.1:{port}"

for idx in $(seq 0 15); do
  port=$((9000 + idx))
  JOB_COMPLETION_INDEX=$idx UVICORN_PORT=$port \
    uvicorn app.pe:app --host 127.0.0.1 --port $port --log-level warning &
done