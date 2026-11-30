#!/usr/bin/env bash
# Entry point of the "app" image. Shortcuts:  cli | download-data | <any command>
set -e
case "${1:-}" in
  cli)            shift; exec python /app/CLI/nasa_cli.py "$@" ;;
  download-data)  shift; exec python /app/Engine/scripts/download_data.py "$@" ;;
  *)              exec "$@" ;;
esac
