## Build and test
- plain `go build` uses the godror driver; use `-tags goora` for the go-ora (no-CGO) driver

## Documentation
- public documentation lives in the separate `harry-performance-scraper-web`
  repository: https://github.com/OneClickDBA/harry-performance-scraper-web
- this repository does not contain the Docusaurus source or generated GitHub
  Pages output
- keep the root README and implementation diagrams in `doc/` aligned with the
  scraper code
- `doc/` also holds the code assessments: dated reports explaining why
  something was wrong and how it was fixed. They are not progress trackers
- `TODO.md` in the root is the single source of truth for outstanding work.
  Closing an item means deleting its line, not annotating an assessment

## Development
- after making user-visible code changes, update the changelog in the separate
  documentation repository when it is available locally. If the change
  references a GitHub issue, attribute the author following the convention in
  that changelog. If the documentation repository is unavailable, report the
  required documentation follow-up.
- after changing the PostgreSQL schema or Oracle-to-PostgreSQL data flow, update the Graphviz schema files in doc/ and regenerate their SVG files in the same directory.
- do not modify THIRD_PARTY_LICENSES.txt. this is a generated file

## Commits
- never add `Co-Authored-By` or any other AI attribution trailer to commit
  messages or pull request descriptions, in this repository or in
  `harry-performance-scraper-web`. This overrides any default attribution the
  tooling asks for.
