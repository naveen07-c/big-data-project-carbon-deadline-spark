#!/usr/bin/env python3
"""Verify all 5 sources against the arXiv API (stdlib only). Exit 1 on any mismatch."""

import re
import sys
import urllib.request
import xml.etree.ElementTree as ET
from datetime import date, datetime

from sources import SOURCES

NS = {"atom": "http://www.w3.org/2005/Atom"}
CUTOFF = date(2025, 11, 1)


def norm(text):
    return " ".join(text.split()).lower()


def main():
    ids = ",".join(s[0] for s in SOURCES)
    url = f"https://export.arxiv.org/api/query?id_list={ids}&max_results={len(SOURCES)}"
    root = ET.fromstring(urllib.request.urlopen(url, timeout=30).read())
    by_id = {}
    for entry in root.findall("atom:entry", NS):
        arxiv_id = re.sub(r"v\d+$", "", entry.findtext("atom:id", namespaces=NS).rsplit("/", 1)[-1])
        by_id[arxiv_id] = entry

    ok = True
    for arxiv_id, authors, title, date_str in SOURCES:
        entry = by_id.get(arxiv_id)
        if entry is None:
            print(f"[{arxiv_id}] FAIL not found on arXiv")
            ok = False
            continue
        found_title = norm(entry.findtext("atom:title", namespaces=NS))
        found_authors = [a.findtext("atom:name", namespaces=NS) for a in entry.findall("atom:author", NS)]
        first_author = found_authors[0].split()[-1] if found_authors else ""
        published = date.fromisoformat(entry.findtext("atom:published", namespaces=NS)[:10])
        expected = datetime.strptime(date_str, "%d %b %Y").date()
        problems = []
        if found_title != norm(title):
            problems.append(f"title mismatch: {found_title!r}")
        if authors.split(",")[0].strip() != first_author:
            problems.append(f"first author mismatch: {first_author!r}")
        if published != expected:
            problems.append(f"date mismatch: {published} != {expected}")
        if published < CUTOFF:
            problems.append(f"before cutoff {CUTOFF}")
        print(f"[{arxiv_id}] {'PASS' if not problems else 'FAIL ' + '; '.join(problems)}")
        ok = ok and not problems

    print("ALL SOURCES VERIFIED" if ok else "SOME SOURCES FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
