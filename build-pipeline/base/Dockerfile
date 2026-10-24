# Base image for every participant agent (and for our own referee image).
#
# Everything a bot is allowed to import is installed here. Team images are
# built on top of this with NO network, so a team can only "install" packages
# that are already in base/requirements.txt.
#
# Build it for the VMs' architecture (x86), even from an Apple Silicon Mac:
#   docker build --platform linux/amd64 -t heads-up-base:dev build-pipeline/base
#
# Before the event, pin the python image by digest (python:3.12-slim-bookworm@sha256:...)
# and give the agent Dockerfile this image's digest, so every build gets the same environment.

FROM python:3.12-slim-bookworm

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_ROOT_USER_ACTION=ignore \
    OMP_NUM_THREADS=1 \
    OPENBLAS_NUM_THREADS=1 \
    MKL_NUM_THREADS=1

COPY requirements.txt /opt/heads-up/allowed-requirements.txt
RUN pip install -r /opt/heads-up/allowed-requirements.txt

LABEL org.tamudatathon.heads-up.role="base"
