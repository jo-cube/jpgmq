"""The example and integration suite compile every quoted application snippet."""
from pathlib import Path
import re
import unittest

ROOT = Path(__file__).resolve().parents[1]


class GuideTest(unittest.TestCase):
    def test_jvm_examples_are_quoted_from_compiled_sources(self):
        for language, suffix in (("kotlin", "*.kt"), ("java", "*.java")):
            sources = [path.read_text() for base in ("examples/consumer/src/main", "src/integrationTest")
                       for path in (ROOT / base).rglob(suffix)]
            for page in [ROOT / "README.md", *(ROOT / "docs").rglob("*.md")]:
                for block in re.findall(rf"^```{language}\n(.*?)^```", page.read_text(), re.M | re.S):
                    with self.subTest(page=page.name, snippet=block.splitlines()[0]):
                        # Quoting a nested block may remove its common indentation.
                        lines = [re.escape(line) for line in block.rstrip().splitlines()]
                        pattern = re.compile(r"^( *)" + r"\n\1".join(lines) + "$", re.M)
                        self.assertTrue(any(pattern.search(text) for text in sources),
                                        "Quote a complete block from the example or integration tests.")
