# 프로듀서와 컨슈머가 같이 쓰는 이미지. 어느 쪽을 실행할지는 docker-compose.yml의 command가 정한다.
FROM python:3.12-slim

WORKDIR /app
COPY ingest/requirements.txt ingest/requirements.txt
RUN pip install --no-cache-dir -r ingest/requirements.txt

# root가 아닌 사용자로 실행한다. 체크포인트 폴더를 미리 만들어 두면,
# 처음 붙는 Docker named volume이 이 소유권을 그대로 물려받아 프로듀서가 위치를 저장할 수 있다.
RUN useradd --create-home --uid 10001 app \
    && mkdir -p /app/.checkpoint \
    && chown app:app /app/.checkpoint
COPY ingest/ ingest/
USER app

# 로그를 버퍼에 쌓지 않고 바로 내보내 docker compose logs에서 실시간으로 보이게 한다
ENV PYTHONUNBUFFERED=1
