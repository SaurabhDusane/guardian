"""Proposed code that redefines what its module already has."""

from __future__ import annotations

import pytest

from guardian.agent.names import with_imports, without_clashes

SOURCE = """\
from typing import Any
import pandas as pd


def _number(x):
    return float(x)


def _text(x):
    return x.strip()


def parse(x):
    return _number(_text(x))
"""


def _run(code: str, value: str):
    """What the appended ``parse_fix1`` returns, with the module's own names intact."""
    namespace: dict = {}
    fixed = without_clashes(SOURCE, code, "parse_fix1", "parse")
    exec(SOURCE + "\n\n" + fixed, namespace)
    assert namespace["parse"](" 1 ") == 1.0  # the live one still works as before
    return namespace["parse_fix1"](value)


@pytest.mark.parametrize(
    ("code", "value", "expected"),
    [
        # The live function's name instead of the asked one, as a wrapper of it.
        ("def parse(x):\n    return parse(x.replace(' kr', ''))\n", "2 kr", 2.0),
        # The same with imports the module has.
        (
            "import pandas as pd\nfrom typing import Any\n\ndef parse(x):\n    return 7\n",
            "2 kr",
            7,
        ),
        # A helper of its own under a taken name, used by the new function.
        (
            "def _number(x):\n    return _number(x.replace('kr', ''))\n\n\n"
            "def parse_fix1(x):\n    return _number(x)  # ü _number\n",
            "3kr",
            3.0,
        ),
        # A word-for-word copy of a helper.
        (
            "def _text(x):\n    return x.strip()\n\n\n"
            "def parse_fix1(x):\n    return parse(_text(x)[1:])\n",
            " €4",
            4.0,
        ),
        # Both names at once.
        (
            "def _number(x):\n    return 5\n\n\ndef parse(x):\n    return _number(_text(x))\n",
            "x",
            5,
        ),
    ],
)
def test_a_redefined_function_is_renamed_and_the_module_keeps_its_own(code, value, expected):
    assert _run(code, value) == expected


@pytest.mark.parametrize(
    "code",
    [
        "def parse_fix1(x):\n    return x\n",  # nothing to do
        "def parse_fix1(x:\n",  # does not parse
        "import re as pd\n\n\ndef parse_fix1(x):\n    return x\n",  # another module as pd
        "_number = 1\n\n\ndef parse_fix1(x):\n    return x\n",
        "def _number(x):\n    return 1\n\n\ndef parse_fix1(_number):\n    return _number\n",
    ],
)
def test_anything_else_is_left_for_the_check_to_refuse(code) -> None:
    assert without_clashes(SOURCE, code, "parse_fix1", "parse") == code


@pytest.mark.parametrize(
    ("code", "added"),
    [
        ("def f(x):\n    return re.sub('a', '', x) + str(np.nan) + str(pd.NA)\n", ["np", "re"]),
        ("import re\n\n\ndef f(x):\n    return re.sub('a', '', x)\n", []),
        ("def f(x):\n    import re\n    return re.sub('a', '', x)\n", []),
        ("def f(x, re):\n    return re + x\n", []),  # another meaning
        ("def f(x):\n    return datetime.now()\n", []),  # the module or the class?
        ("def f(x:\n", []),
    ],
)
def test_a_forgotten_import_is_added_where_it_can_mean_one_thing(code, added) -> None:
    lines = {"np": "import numpy as np\n", "re": "import re\n"}
    assert with_imports(SOURCE, code) == "".join(lines[name] for name in added) + code
