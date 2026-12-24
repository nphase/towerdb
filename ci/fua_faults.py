# SPDX-License-Identifier: BUSL-1.1
"""Both barriers under explicit error completion and submission failure."""
import json
from pathlib import Path
import sys
import tempfile

from flush_faults import trial


if __name__ == "__main__":
    with Path(sys.argv[1]).open("x") as out:
        for runtime in (False, True):
            for fua in (True, False):
                for failure in (None, "submit1", "complete1", "submit2", "complete2"):
                    with tempfile.TemporaryDirectory() as tmp:
                        result = trial(Path(tmp), failure, runtime, fua)
                    print(json.dumps(dict(result, fua=fua)), file=out, flush=True)
