# Organizer Dockerfile used for EVERY participant submission.
#
# build_one.py builds with `-f build-pipeline/agent/Dockerfile` and the team's
# repo as the build context, so any Dockerfile in the team's repo is ignored.
# The team's .dockerignore still applies (it keeps their image small).
#
# Built with `docker build --network=none`: the pip step below can only use
# packages already in the base image. `--no-index` turns anything else into a
# clear "from versions: none" error instead of a download.

ARG BASE_IMAGE
FROM ${BASE_IMAGE}

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-index -r requirements.txt

COPY . .

# Run as an unprivileged user; the tournament also runs the container read-only.
USER 65534:65534
ENV PORT=8080
EXPOSE 8080

CMD ["python", "agent.py"]
