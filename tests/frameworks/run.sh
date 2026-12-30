#!/bin/bash
# Do the examples in skills/funcache-in-code work? Every program reads a view with UUID() twice, with a cache hint and
# without. The same answer twice means that it came from the cache.
#   run.sh python|node|ruby|php|go|java|dotnet ...      needs Docker, and the variables:
#   DB_HOST DB_PORT (of the proxy) DB_USER DB_PASS DB_NAME (with the view: see setup.sql)
cd "$(dirname "$0")" || exit 1
go() {
  image=$1; shift
  docker run --rm --network host -e DB_HOST -e DB_PORT -e DB_USER -e DB_PASS -e DB_NAME -v "$PWD/$lang:/src:ro" -w /work \
    "$image" sh -c "cp -r /src/. /work/; { $1; } >/tmp/log 2>&1 || { tail -30 /tmp/log; exit 1; }; $2"
}
bad=0
for lang in "$@"; do
  case $lang in
    python) out=$(go python:3.13-slim "pip install -q sqlalchemy django pymysql cryptography" "python main.py") ;;
    node) out=$(go node:24-slim "npm install --silent mysql2 knex typeorm reflect-metadata sequelize drizzle-orm" "node main.js") ;;
    ruby) out=$(go ruby:3.4 "gem install --silent activerecord trilogy" "ruby main.rb") ;;
    php) out=$(go php:8.4-cli "docker-php-ext-install pdo_mysql; apt-get update; apt-get install -y unzip; curl -sS https://getcomposer.org/installer | php; php composer.phar require --no-interaction illuminate/database doctrine/dbal" "php main.php") ;;
    go) out=$(go golang:1.25 "go mod init t; go mod tidy" "go run .") ;;
    java) out=$(go maven:3.9-eclipse-temurin-21 "mvn -q -B compile" "mvn -q -B exec:java -Dexec.mainClass=Main") ;;
    dotnet) out=$(go mcr.microsoft.com/dotnet/sdk:9.0 "dotnet build -v q" "dotnet run --no-build") ;;
    *) echo "unknown: $lang"; exit 1 ;;
  esac
  # name|first answer|second answer
  echo "$out" | awk -F'|' -v l="$lang" '
    NF == 3 && $2 != "" { n++; cached = $2 == $3; want = $1 !~ /without/; r = cached == want ? "ok  " : "FAIL"; bad += cached != want
                          printf "%s %s: %s: %s\n", r, l, $1, cached ? "cached" : "not cached"; next }
    { print "     " $0 }
    END { exit bad || !n }' || bad=1
done
exit $bad
