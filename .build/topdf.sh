#!/usr/bin/env bash
# Generuje PDF-y raportów do pdf/. Wymaga python3, firefox i geckodriver (bez pip).
# z5-masking.pdf to wydruk notatnika (marimo → Download as HTML → Ctrl+P), nie powstaje stąd.
set -euo pipefail
cd "$(dirname "$0")/.."

cel="${1:-all}"
case "$cel" in all|lineage|floci) ;; *) echo "użycie: $0 [all|lineage|floci]" >&2; exit 1 ;; esac

if [[ $cel == all || $cel == lineage ]]; then
  python3 .build/md2pdf.py zadanie1_lineage.md pdf/z5-lineage.pdf --title "z5 – raport lineage" --zalacznik
fi
if [[ $cel == all || $cel == floci ]]; then
  python3 .build/md2pdf.py zadanie3_floci.md pdf/z5-floci.pdf --title "z5 – floci"
fi
