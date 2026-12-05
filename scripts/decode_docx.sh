#!/usr/bin/env bash
# Decode base64-stored .docx artifacts back to binary files.
# The GitHub MCP text-push channel only carries text, so the Word documents
# are stored as .b64 in docs/. Run this to restore them.
set -e
cd "$(dirname "$0")/../docs"

decode() {
  # $1 = b64 file, $2 = output docx name
  base64 -d "$1" > "$2"
  echo "✅ $2"
}

decode "BD01_Formatted.docx.b64" "BD-01 Carbon- and Deadline-Aware Task Scheduling for Apache Spark_Formatted.docx"
decode "BD01_Project_Writeup.docx.b64" "BD-01_Project_Writeup.docx"
decode "literature_review_pro.docx.b64" "literature_review_pro.docx"
decode "literature_review_pandoc.docx.b64" "literature_review.docx"

echo
echo "All Word documents restored to docs/."