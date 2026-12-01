import sys
from .cli import core_main, muninn_main

if len(sys.argv) > 1 and sys.argv[1] == "muninn":
    del sys.argv[1]
    raise SystemExit(muninn_main())
raise SystemExit(core_main())
