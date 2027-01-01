#!/usr/bin/env bash
# Builds and checks the Docusaurus site with the Next.js pages of website/site, into website/build.
# If a merged pull request already removed a part of it, checks out the last commit that has all of
# it, so the live site stays as it was until every part of the new site is in. Needs the full git
# history. See website-stage.sh.
set -euo pipefail

has_previous_site() {
  local part
  for part in docusaurus.config.ts site/package.json src/theme/Root.tsx static/CNAME; do
    git cat-file -e "$1:website/$part" 2>/dev/null || return 1
  done
}

main() {
  cd "$(git rev-parse --show-toplevel)"
  if ! has_previous_site HEAD; then
    local commit found=
    for commit in $(git rev-list --first-parent HEAD); do
      if has_previous_site "$commit"; then
        found=$commit
        break
      fi
    done
    [ -n "$found" ] || { echo "No commit has the whole Docusaurus site" >&2; exit 1; }
    echo "Building the Docusaurus site of $found"
    git checkout --quiet --detach "$found"
  fi

  cd website
  npm ci
  npm run build
  (
    cd site
    npm ci
    npm run format:check
    npm run lint
    npm run build
    npm run typecheck
    npm run hybrid:merge
    npm run search:index
  )
  # The copies of robots.txt and llms.txt in static/ follow the docs. The build writes its own.
  npm run seo:files
  npm run seo:check
  (cd site && npm run site:check -- --no-baseline)
}

# In a function, because the checkout above can remove this file while it runs.
main
exit
