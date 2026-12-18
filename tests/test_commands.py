# SPDX-License-Identifier: Apache-2.0
"""Table tests for the reply command parser (impl plan 0-1)."""
import unittest
import tests  # noqa: F401  (shared fixture)

from gougi.core.commands import parse_command


CASES = [
    # (input, expected kind, expected body)
    ("作業:", "promote", ""),
    ("作業：", "promote", ""),               # full-width colon folds
    (" 作業: これで進めて", "promote", "これで進めて"),
    ("@seat-j 作業:", "promote", ""),
    ("@seat-j @seat-b 相談: 論点を整理したい", "consult", "論点を整理したい"),
    ("相談:", "consult", ""),
    ("新規: 別の依頼です", "new", "別の依頼です"),
    ("別件で作業: もう一つ作って", "promote_separate", "もう一つ作って"),
    ("承認", "approve", ""),
    ("承認 ", "approve", ""),
    ("修正: 予算の節を直して", "amend", "予算の節を直して"),
    # prose that must NOT parse as a command
    ("相談してから決めたい", "none", "相談してから決めたい"),
    ("作業してほしい", "none", "作業してほしい"),
    ("新規の依頼です", "none", "新規の依頼です"),
    ("承認しました", "none", "承認しました"),
    ("一行目です\n作業:", "none", "一行目です"),
    ("", "none", ""),
    (None, "none", ""),
]


class ParseCommandTest(unittest.TestCase):
    def test_table(self):
        for text, kind, body in CASES:
            with self.subTest(text=text):
                self.assertEqual(parse_command(text), (kind, body))


if __name__ == "__main__":
    unittest.main()
