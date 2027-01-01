#!/usr/bin/env bash
# The move of queryflux.dev from Docusaurus to Next.js comes in several pull requests that can be
# merged in any order. Prints which site to build:
#   new       every part of the Next.js site is in, and the Docusaurus site is gone
#   previous  some parts are still missing: build the Docusaurus site, as before
# Once all parts are merged, the "previous" steps in the workflows and these scripts can go.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

stage=new
for part in next.config.ts app lib components styles public/CNAME content-dates.json; do
  [ -e "website/$part" ] || stage=previous
done
for part in docusaurus.config.ts src site static/CNAME; do
  [ ! -e "website/$part" ] || stage=previous
done
echo "$stage"
