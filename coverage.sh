#!/usr/bin/env bash
set -x

# Protobuf schema registry schema evolution tests register the same message type
# in the same package. These are compiled in the same binary (the test), and by default
# proto panics in such a situation. Setting this envvar ignores that check
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=ignore
# golang packages that will be used for either testing or will be assessed for coverage
pck1=github.com/zillow/zkafka/v3
pcksr=$pck1/zkafkasr
# packages instrumented for coverage by every test binary
coverpkgs=$pck1,$pcksr

topdir=$(pwd)

# binary result filepaths
root_res=$topdir/root.res
sr_res=$topdir/sr.res
source_res=$topdir/source.res

# go cover formatted files
root_out=$topdir/root.out
sr_out=$topdir/sr.out
source_out=$topdir/source.out

cover_out=$topdir/cover.out

function quit() {
  echo "Error in coverage.sh. Stopping processing";
  exit;
}
# change to example directory for execution (because it uses hardcoded filepaths, and the testable
# examples don't work when executed outside of that directory
go test --tags=evolution_test -c -coverpkg=$coverpkgs -covermode=atomic -o "$root_res" $pck1
# convert binary to go formatted
go tool  test2json -t "$root_res" -test.v -test.coverprofile "$root_out"

go test -c -coverpkg=$coverpkgs -covermode=atomic -o "$sr_res" $pcksr
go tool test2json -t "$sr_res" -test.v -test.coverprofile "$sr_out"

# test/ is its own module (so its fixtures stay out of zkafka's module graph), so build it from inside that module.
# -coverpkg still instruments the zkafka packages, which the test module resolves through a replace to ../
(cd "$topdir/test" && go test --tags=evolution_test -c -coverpkg=$coverpkgs -covermode=atomic -o "$source_res" .)
(cd "$topdir/test" && go tool test2json -t "$source_res" -test.v -test.coverprofile "$source_out")

# delete aggregate file
rm "$cover_out"

# combine the results (the first line should be omitted on subsequent appends)
cat "$root_out" >> "$cover_out"
tail -n+2 "$sr_out" >> "$cover_out"
tail -n+2 "$source_out" >> "$cover_out"

# print aggregated results
go tool cover -func="$cover_out"
go tool cover -html="$cover_out" -o cover.html
