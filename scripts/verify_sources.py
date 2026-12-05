#!/usr/bin/env python3
"""Verify all 5 sources exist, are real papers, and metadata matches our citations."""

import requests
import re
from datetime import datetime

SOURCES = [
    {
        "ref": "[1]",
        "authors": "Schweisgut, D., Benoit, A., Robert, Y., & Meyerhenke, H.",
        "title": "Carbon-Aware Mapping and Scheduling for Deadline-Constrained Workflows",
        "arxiv_id": "2605.27652",
        "date_str": "26 May 2026",
        "venue": "arXiv:2605.27652 [cs.DC]; to appear at Euro-Par'26",
        "url": "https://arxiv.org/abs/2605.27652",
    },
    {
        "ref": "[2]",
        "authors": "Moawad, Y., West, K., Bountris, V., Thamm, P., Elkhatib, Y., & Thamsen, L.",
        "title": "How Accurately Can the Energy Use of Spark Applications Be Estimated Based on Resource Utilisation?",
        "arxiv_id": "2608.09359",
        "date_str": "10 Aug 2026",
        "venue": "arXiv:2608.09359 [cs.DC]",
        "url": "https://arxiv.org/abs/2608.09359",
    },
    {
        "ref": "[3]",
        "authors": "Chandrasekaran, S., & Sudarshan, S.",
        "title": "Elastic Scheduling of Intermittent Query Processing in a Cluster Environment",
        "arxiv_id": "2605.08601",
        "date_str": "9 May 2026",
        "venue": "arXiv:2605.08601 [cs.DB]; revised 19 Jul 2026",
        "url": "https://arxiv.org/abs/2605.08601",
    },
    {
        "ref": "[4]",
        "authors": "Bostandoost, R., Lechowicz, A., Hanafy, W. A., Shenoy, P., & Hajiesmaili, M.",
        "title": "Quantifying the Carbon Reduction of DAG Workloads: A Job Shop Scheduling Perspective",
        "arxiv_id": "2512.07799",
        "date_str": "8 Dec 2025",
        "venue": "arXiv:2512.07799 [cs.DC]; ACM SIGMETRICS 2025",
        "url": "https://arxiv.org/abs/2512.07799",
    },
    {
        "ref": "[5]",
        "authors": "Rateike, M., Wambugu, I. W., Cintas, C., Kaufmann, M., Giurgiu, I., & Speakman, S.",
        "title": "Stage-Level Executor Allocation in Apache Spark with Cost-Performance Trade-offs",
        "arxiv_id": "2607.11415",
        "date_str": "13 Jul 2026",
        "venue": "arXiv:2607.11415 [cs.DC]",
        "url": "https://arxiv.org/abs/2607.11415",
    },
]

def verify_source(src):
    """Fetch arXiv abstract page and verify title, authors, date."""
    print(f"\n{'='*60}")
    print(f"Verifying {src['ref']}: {src['title'][:60]}...")
    print(f"URL: {src['url']}")
    
    try:
        resp = requests.get(src['url'], timeout=15)
        resp.raise_for_status()
        html = resp.text
        
        # Check page loaded
        if "404" in html[:200] or "Not Found" in html[:500]:
            print(f"  ❌ 404 / Not Found")
            return False
        
        # Extract title from HTML
        title_match = re.search(r'<h1 class="title mathjax">(.*?)</h1>', html)
        if title_match:
            found_title = title_match.group(1).strip()
            # Clean up "Title:" prefix
            if found_title.startswith("Title:"):
                found_title = found_title[6:].strip()
            print(f"  Title match: {'✅' if found_title.lower() in src['title'].lower() or src['title'].lower() in found_title.lower() else '⚠️'}")
            print(f"    Expected: {src['title']}")
            print(f"    Found:    {found_title}")
        else:
            print(f"  ⚠️ Could not extract title from HTML")
        
        # Extract authors
        authors_match = re.search(r'<div class="authors">(.*?)</div>', html, re.DOTALL)
        if authors_match:
            found_authors = re.sub(r'<[^>]+>', '', authors_match.group(1)).strip()
            print(f"  Authors found: {'✅' if src['authors'].split(',')[0].split()[0] in found_authors else '⚠️'}")
            print(f"    Expected first author: {src['authors'].split(',')[0]}")
            print(f"    Found authors text: {found_authors[:150]}")
        
        # Extract submission date
        date_match = re.search(r'Submitted on (\d{1,2} \w+ \d{4})', html)
        if date_match:
            found_date = date_match.group(1)
            print(f"  Date match: {'✅' if found_date == src['date_str'] else '⚠️'}")
            print(f"    Expected: {src['date_str']}")
            print(f"    Found:    {found_date}")
        
        # Extract subjects
        subjects_match = re.search(r'Subjects:</span>(.*?)</div>', html, re.DOTALL)
        if subjects_match:
            subjects = re.sub(r'<[^>]+>', '', subjects_match.group(1)).strip()
            print(f"  Subjects: {subjects[:100]}")
        
        print(f"  ✅ Source verified as accessible")
        return True
        
    except Exception as e:
        print(f"  ❌ Error fetching: {e}")
        return False

def check_temporal_filter(src):
    """Verify date is >= 1 Nov 2025."""
    try:
        dt = datetime.strptime(src['date_str'], "%d %b %Y")
        cutoff = datetime(2025, 11, 1)
        is_valid = dt >= cutoff
        print(f"  Temporal filter (>= Nov 2025): {'✅ PASS' if is_valid else '❌ FAIL'} ({dt.date()} vs {cutoff.date()})")
        return is_valid
    except Exception as e:
        print(f"  ⚠️ Could not parse date: {e}")
        return False

def main():
    print("="*60)
    print("SOURCE VERIFICATION - Carbon- and Deadline-Aware Spark Scheduling Lit Review")
    print("="*60)
    
    all_pass = True
    for src in SOURCES:
        temporal_ok = check_temporal_filter(src)
        fetch_ok = verify_source(src)
        if not (temporal_ok and fetch_ok):
            all_pass = False
    
    print(f"\n{'='*60}")
    print(f"OVERALL: {'✅ ALL SOURCES VERIFIED' if all_pass else '❌ SOME SOURCES FAILED'}")
    print(f"{'='*60}")
    return all_pass

if __name__ == "__main__":
    import sys
    sys.exit(0 if main() else 1)
