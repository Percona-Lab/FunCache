# PostgreSQL with its tests, compiled from the source of the same version.
FROM postgres:18
RUN V=$(postgres -V | awk '{print $3}') && apt-get update -qq && apt-get install -y -qq --no-install-recommends build-essential curl ca-certificates bzip2 bison flex perl pkg-config libicu-dev libreadline-dev zlib1g-dev >/dev/null \
 && curl -fsSL https://ftp.postgresql.org/pub/source/v$V/postgresql-$V.tar.bz2 | tar xj -C / && mv /postgresql-$V /pg && cd /pg && ./configure -q --prefix=/opt/pg --without-readline && make -s -j8 install >/dev/null \
 && make -s -C src/test/regress -j8 all install >/dev/null && make -s -C src/test/isolation -j8 all >/dev/null && chown -R postgres /pg
