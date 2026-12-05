#!/usr/bin/env python3
"""Convert plain [N] citation markers in the body text into clickable
markdown links [N](url) so they render as hyperlinks in the DOCX export.

Rules:
- Replace standalone citation markers [1], [2], ... with [1](url), ...
- Handle adjacent citations like [1][4] -> [1](url1)[4](url4)
- Do NOT touch markers already followed by '(' (already linked)
- Do NOT touch the References section (keep plain numbered list there)
"""

import re
import sys

# Map citation number -> primary source URL
URLS = {
    1: "https://arxiv.org/abs/2605.27652",
    2: "https://arxiv.org/abs/2608.09359",
    3: "https://arxiv.org/abs/2605.08601",
    4: "https://arxiv.org/abs/2512.07799",
    5: "https://arxiv.org/abs/2607.11415",
}

# Match one or more adjacent citation markers [N][M]... not already linked
CITATION_RE = re.compile(r"(\[(\d+)\](?!\())+")


def replace_citations(text):
    def repl(match):
        # match.group(0) is like "[1][4]"
        # find all [N] inside
        parts = re.findall(r"\[(\d+)\]", match.group(0))
        out = []
        for n in parts:
            n_int = int(n)
            url = URLS.get(n_int, "#")
            out.append(f"[{n}]({url})")
        return "".join(out)

    return CITATION_RE.sub(repl, text)


def main():
    input_path = sys.argv[1] if len(sys.argv) > 1 else "literature_review.md"
    output_path = sys.argv[2] if len(sys.argv) > 2 else "literature_review_linked.md"

    with open(input_path, "r", encoding="utf-8") as f:
        text = f.read()

    # Split at the References section so we don't linkify the reference list
    marker = "## References"
    if marker in text:
        head, sep, tail = text.partition(marker)
        head = replace_citations(head)
        # In the references section, keep citations plain but ensure each ref
        # number is followed by its URL on the same line is already present.
        new_text = head + sep + tail
    else:
        new_text = replace_citations(text)

    with open(output_path, "w", encoding="utf-8") as f:
        f.write(new_text)

    print(f"Wrote {output_path}")


if __name__ == "__main__":
    main()
