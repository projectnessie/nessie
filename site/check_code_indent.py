#  Copyright (C) 2022 Dremio
#
#  Licensed under the Apache License, Version 2.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#
#  http://www.apache.org/licenses/LICENSE-2.0
#
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.
"""Check that each code block in the site docs ends with the same indentation as it starts."""

import re
import sys
from pathlib import Path

SITE = Path(__file__).resolve().parent
# The Markdown sources of the site, and the versioned docs that the site build pulls into build/versions
SOURCES = ("docs", "in-dev", "build/versions")
CODE_BLOCK_FENCE = re.compile(r"^ *```")


def misindented_code_blocks(markdown: Path) -> list[int]:
    """Return the line numbers of the code block fences that do not match the indentation of the opening fence."""
    errors: list[int] = []
    opening_fence: str | None = None
    with markdown.open() as lines:
        for line_no, line in enumerate(lines, start=1):
            match = CODE_BLOCK_FENCE.match(line)
            if not match:
                continue
            if opening_fence is None:
                opening_fence = match.group(0)
            else:
                if len(match.group(0)) != len(opening_fence):
                    errors.append(line_no)
                opening_fence = None
    return errors


def main() -> None:
    """Report misindented code blocks in the site docs, and exit with status 1 if there are any."""
    found_errors = False
    for source in SOURCES:
        for markdown in sorted((SITE / source).glob("**/*.md")):
            for line_no in misindented_code_blocks(markdown):
                print(f"Code block ending with wrong indentation {markdown.relative_to(SITE)}:{line_no}")
                found_errors = True
    if found_errors:
        print("Some code blocks had an invalid indentation!")
        sys.exit(1)
    print("All code blocks had the right indentation!")


if __name__ == "__main__":
    main()
