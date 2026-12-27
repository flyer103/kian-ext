# Kian container worker image.
#
# The image carries the base OS packages and the unprivileged builder user.
# The kiand binary, Node + agent CLIs, gh and the Rust toolchains are mounted
# from the host by the pool controller, so the same image follows host
# upgrades without a rebuild.
#
#   docker build -t kian-worker:local contrib/kian-pool

FROM ubuntu:22.04
ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update -qq && apt-get install -y -qq --no-install-recommends \
    ca-certificates git curl jq openssh-client python3 procps \
    libstdc++6 libssl3 libatomic1 \
    && rm -rf /var/lib/apt/lists/*

# /opt/node is a read-only bind mount at run time.
RUN for c in node npm npx corepack claude codex pi dsh pnpm yarn; do \
      ln -sf /opt/node/bin/$c /usr/local/bin/$c; \
    done

RUN groupadd -g 996 builder \
    && useradd -u 996 -g 996 -m -d /srv/work -s /bin/bash builder \
    && chown 996:996 /srv/work

ENV HOME=/srv/work \
    PATH=/opt/kian/bin:/opt/node/bin:/srv/work/.cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    RUSTUP_HOME=/srv/work/.rustup \
    CARGO_HOME=/srv/work/.cargo

WORKDIR /srv/work
USER 996:996
ENTRYPOINT ["/opt/kian/bin/kiand"]
