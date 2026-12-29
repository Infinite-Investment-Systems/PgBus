"""`python -m pgbus ...`: the same as the `pgbus` command (see pgbus.cli)."""

import sys

from pgbus.cli import main

if __name__ == "__main__":
    sys.exit(main())
