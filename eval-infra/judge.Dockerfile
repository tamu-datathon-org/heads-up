# docker/judge.Dockerfile - the internal judge (judge-core.py) as an image.
#
# One tournament pod runs this image to referee ONE half of a match: it talks
# to the two agent pods (through their Services) and writes the result to Postgres.
#
# Build it from the folder that holds judge-core.py (push_judge.sh does this):
#     docker build -f docker/judge.Dockerfile -t judge .
#
# Settings come from environment variables the scheduler sets on the pod:
#     DATABASE_URL, MATCH_ID, HALF, AGENT1_URL, AGENT2_URL,
#     AGENT1_TOKEN, AGENT2_TOKEN, JOB_NAME
#
# We use plain python:3.12-slim (not the agents' base image) so the judge
# never depends on what is installed for students' bots.
FROM python:3.12-slim

# PYTHONUNBUFFERED: print() shows up in `kubectl logs` right away.
# PYTHONDONTWRITEBYTECODE: don't litter the image with .pyc files.
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1

WORKDIR /app

# Install packages first, in their own layer, so changing the Python files
# later doesn't re-run pip.
COPY requirements-judge.txt .
RUN pip install --no-cache-dir -r requirements-judge.txt

# The judge needs these four files side by side (judge-core.py imports the rest).
COPY evaluator.py game.py judge_engine.py judge-core.py ./

# Don't run as root: the judge only needs to read its own files.
RUN useradd --create-home --uid 10001 judge
USER judge

# `docker run judge-image --match-id 42 --half 1` passes the options through,
# but in the tournament everything comes from environment variables.
ENTRYPOINT ["python", "judge-core.py"]
