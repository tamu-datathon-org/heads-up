# The tournament judge image: plays ONE half and writes it to Postgres.
#
# The game itself (judge_engine.py, game.py, evaluator.py) is copied unchanged
# from participant-bundle/, passed in as a second build context named "bundle":
#
#   docker build --build-context bundle=participant-bundle \
#       -t heads-up-judge evaluation/judge
#
# Images for the GCP VM also need --platform linux/amd64.

FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

RUN pip install --no-cache-dir --disable-pip-version-check "psycopg[binary]>=3.2,<4" \
 && useradd --uid 10001 --no-create-home --shell /usr/sbin/nologin judge

WORKDIR /judge
COPY --from=bundle judge_engine.py game.py evaluator.py ./
COPY tournament_judge.py ./

USER 10001
ENTRYPOINT ["python", "tournament_judge.py"]
CMD ["play-half"]
