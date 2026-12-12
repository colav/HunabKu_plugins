# Changelog

## 0.0.1-alpha - 2026-11-02

- New plugin: `/dam` endpoints over the `dam` database (Minciencias open data captured by Yuku and the
  CvLAC/GrupLAC collections of cvlac-json 0.9 and gruplac-json).
- Catalog and CvLAC profiles; GrupLAC with paginated members and production (JSON and JSON-LD).
- Normalized projects and persons (`minciencias_<entity>_vNN`) with `prov:wasDerivedFrom` links to the
  scraped sources.
- Compressed JSON-LD dumps (`python -m hunabku_dam.dump`, served under `/dam/dumps`).
- Requires `gruplac-json>=0.4.1.dev0` (`to_jsonld`, merged in restrepo/gruplac-json#5 after 0.4.0) and
  `cvlac-json>=0.7`.
- apidoc and a WSGI entry point that keeps the documentation without node; gunicorn `--preload` example
  for production.
