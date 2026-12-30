# ML inference service, linux/amd64. Build from the REPOSITORY ROOT (the root .dockerignore applies):
#   docker build -f services/ml-service-python/Dockerfile -t fraud-ml-service .
# The model directory and the fit ledger are mounted read-only at run time; neither is in the image.
ARG BASE_IMAGE=python:3.11.7-slim@sha256:53d6284a40eae6b625f22870f5faba6c54f2a28db9027408f4dee111f1e885a2

FROM ${BASE_IMAGE}
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PIP_NO_CACHE_DIR=1 PIP_DISABLE_PIP_VERSION_CHECK=1
WORKDIR /app

COPY services/ml-service-python/requirements.serving.lock.txt ./
RUN pip install --no-deps --only-binary=:all: -r requirements.serving.lock.txt && pip check
# Fail the build unless the installed set equals the lockfile (the base image's pip tooling aside).
RUN python -c "import re, importlib.metadata as m; n = lambda s: re.sub(r'[-_.]+', '-', s).lower(); \
want = {n(k): v for k, v in (x.strip().split('==') for x in open('requirements.serving.lock.txt') if '==' in x)}; \
have = {n(d.metadata['Name']): d.version for d in m.distributions()}; \
[have.pop(k, None) for k in ('pip', 'setuptools', 'wheel') if k not in want]; \
assert have == want, sorted(set(have.items()) ^ set(want.items()))"

# Only the serving import closure; .dockerignore admits exactly these files.
COPY services/ml-service-python/api/ api/
COPY services/ml-service-python/inference/ inference/
COPY services/ml-service-python/features/ features/
RUN python -c "import api.app"

USER 10001:10001
EXPOSE 8000
CMD ["python", "-m", "uvicorn", "api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]
