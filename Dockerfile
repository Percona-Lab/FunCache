# The image has the build with FoundationDB and its client library, and runs the proxy, a cache node, and the commands:
#   docker build -t funcache --build-arg TREE=$(git rev-parse 'HEAD^{tree}') .
#   docker run -p 3307:3307 -v ./funcache.toml:/etc/funcache.toml:ro funcache serve -c /etc/funcache.toml
# FDB: the version of the client library. It must be 8.0 for servers with 8.0, and 7.4 for 7.4: --build-arg FDB=7.4.8
FROM rust:1-bookworm AS build
ARG TREE= RELEASE=0 FDB=8.0.1
WORKDIR /src
COPY . .
RUN FDB=$FDB FUNCACHE_TREE=$TREE FUNCACHE_RELEASE=$RELEASE .github/build-release.sh fdb /out \
 && mkdir /image && tar -xzf /out/*.tar.gz -C /image --strip-components 1

FROM debian:12-slim
ARG TREE= VERSION=
# Only security fixes that the base does not have yet.
RUN apt-get update -qq && apt-get upgrade -y -qq && rm -rf /var/lib/apt/lists/* /var/log/apt /var/log/dpkg.log
COPY --from=build /usr/lib/libfdb_c.so /usr/lib/
COPY --from=build /image/funcache /usr/local/bin/
COPY --from=build /image/LICENSE /image/funcache.example.toml /usr/share/doc/funcache/
# Any other user works as well. It writes only where its configuration says.
USER 1001:1001
ENTRYPOINT ["funcache"]
LABEL org.opencontainers.image.title="FunCache" \
      org.opencontainers.image.description="Caching tier for MySQL, MariaDB, PostgreSQL and MongoDB" \
      org.opencontainers.image.source="https://github.com/Percona-Lab/FunCache" \
      org.opencontainers.image.licenses="Apache-2.0" \
      org.opencontainers.image.version="$VERSION" \
      org.opencontainers.image.revision="$TREE"
