FROM apache/superset:6.1.0
USER root
RUN (command -v uv >/dev/null || pip install uv) && uv pip install --python /app/.venv/bin/python psycopg2-binary "trino[sqlalchemy]"
COPY superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 start.sh /app/start.sh
COPY bootstrap.py /app/bootstrap.py
USER superset
CMD ["/app/start.sh"]
