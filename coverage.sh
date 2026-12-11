#!/usr/bin/env bash
set -euo pipefail
set -x

# Protobuf schema registry schema evolution tests register the same message type
# in the same package. These are compiled in the same binary (the test), and by default
# proto panics in such a situation. Setting this envvar ignores that check
export GOLANG_PROTOBUF_REGISTRATION_CONFLICT=ignore
# golang packages that will be used for either testing or will be assessed for coverage
pck1=github.com/zillow/zkafka/v3
pcksr=github.com/zillow/zkafka/zkafkasr
# packages instrumented for coverage by every test binary
coverpkgs=$pck1,$pcksr

topdir=$(pwd)

# binary result filepaths
root_res=$topdir/root.res
sr_res=$topdir/sr.res
source_res=$topdir/source.res
testfmt_res=$topdir/testfmt.res
fake_res=$topdir/fake.res

# go cover formatted files
root_out=$topdir/root.out
sr_out=$topdir/sr.out
source_out=$topdir/source.out
testfmt_out=$topdir/testfmt.out
fake_out=$topdir/fake.out

cover_out=$topdir/cover.out

go test --tags=evolution_test -c -coverpkg=$pck1 -covermode=atomic -o "$root_res" $pck1
go tool test2json -t "$root_res" -test.v -test.coverprofile "$root_out"

# zkafkasr/ is its own module (so schema registry serdes stay out of zkafka's module graph).
(cd "$topdir/zkafkasr" && go test -c -coverpkg=$coverpkgs -covermode=atomic -o "$sr_res" .)
(cd "$topdir/zkafkasr" && go tool test2json -t "$sr_res" -test.v -test.coverprofile "$sr_out")

# test/ is its own module (so its fixtures stay out of zkafka's module graph), so build it from inside that module.
# -coverpkg still instruments the zkafka packages, which the test module resolves through a replace to ../
(cd "$topdir/test" && go test --tags=evolution_test -c -coverpkg=$coverpkgs -covermode=atomic -o "$source_res" .)
(cd "$topdir/test" && go tool test2json -t "$source_res" -test.v -test.coverprofile "$source_out")

# testfmt/ is its own module for zkafka+zfmt integration tests; stitch its coverage into the main report.
(cd "$topdir/testfmt" && go test -c -coverpkg=$pck1 -covermode=atomic -o "$testfmt_res" .)
(cd "$topdir/testfmt" && go tool test2json -t "$testfmt_res" -test.v -test.coverprofile "$testfmt_out")

# fakezkafka/ is its own module (an in-memory ClientProvider); its worker tests exercise zkafka.Work.
(cd "$topdir/fakezkafka" && go test -c -coverpkg=$pck1 -covermode=atomic -o "$fake_res" .)
(cd "$topdir/fakezkafka" && go tool test2json -t "$fake_res" -test.v -test.coverprofile "$fake_out")

# delete aggregate file
rm -f "$cover_out"

# combine the results (the first line should be omitted on subsequent appends)
cat "$root_out" >> "$cover_out"
tail -n+2 "$sr_out" >> "$cover_out"
tail -n+2 "$source_out" >> "$cover_out"
tail -n+2 "$testfmt_out" >> "$cover_out"
tail -n+2 "$fake_out" >> "$cover_out"

# print aggregated results (run from test/, which resolves both zkafka/v3 and zkafkasr)
(cd "$topdir/test" && go tool cover -func="$cover_out")
(cd "$topdir/test" && go tool cover -html="$cover_out" -o "$topdir/cover.html")
