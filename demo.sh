#!/bin/sh
# strata demo: runs the narrated feature demo, then the test suite.
set -e
cd "$(dirname "$0")"
node bin/demo.mjs
echo
npm test
