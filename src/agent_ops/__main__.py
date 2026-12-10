"""Allow ``python -m src.agent_ops`` as well as ``python -m src.agent_ops.daily_brief``."""

import sys

from src.agent_ops.daily_brief import main

if __name__ == "__main__":
    sys.exit(main())
