#!/bin/sh
set -eu
cd "$(dirname "$0")/../.."
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
erlc -Werror -o "$out" src/*.erl checks/lifecycle/*.erl
erl -noshell -pa "$out" -eval '
    case eunit:test(riakpool_lifecycle_tests, [verbose]) of
        ok -> halt(0);
        error -> halt(1)
    end.'
