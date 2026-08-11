# Single image for both the agent run and the verifier run.
#
# This is a C++ debugging task, so the toolchain (compiler, sanitizer runtime,
# build system) is part of the task environment and deliberately stays in the
# final image rather than being confined to a build stage.
FROM public.ecr.aws/docker/library/ubuntu:24.04@sha256:0d39fcc8335d6d74d5502f6df2d30119ff4790ebbb60b364818d5112d9e3e932

ENV DEBIAN_FRONTEND=noninteractive

# Toolchain for the engine, profiling tools, and the verifier's pinned deps.
RUN apt-get update && apt-get install -y --no-install-recommends \
      build-essential \
      cmake \
      ca-certificates \
      gdb \
      python3 \
      python3-pip \
      time \
      util-linux \
      valgrind \
    && pip install --no-cache-dir --break-system-packages \
      pytest==8.4.1 \
      pytest-json-ctrf==0.3.5 \
    && rm -rf /var/lib/apt/lists/*

RUN mkdir -p /app
COPY data/engine /app

# Ship the tree already built, the way a developer would find it after a
# checkout and a first build.
RUN cmake -S /app -B /app/build -DCMAKE_BUILD_TYPE=Release \
    && cmake --build /app/build -j4

WORKDIR /app
