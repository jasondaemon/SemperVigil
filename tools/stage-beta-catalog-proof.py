"""Append the opt-in proof finalizer to the exact installed Publisher shell."""

from hashlib import sha256
from pathlib import Path
import sys


PREIMAGE = "3e2fdcfab009a60fd9a3e310db865db827017a939481129c093652a1e06bc3ed"
SETTLE = b'    "$PUBLISH_PYTHON" -m sempervigil.release_switch settle "$CURRENT_LINK" "$settled_receipt" "$rel_release"\n'
FINALIZE = b'''    if [ "${SV_BETA_PRIVATE_PROOF:-0}" = "1" ] && [ "$followup" = "1" ]; then
      if ! "$PUBLISH_PYTHON" -m sempervigil.beta_catalog_proof \\
        "$CURRENT_LINK" "$settled_receipt" "$BUILD_CONFIG_DIR" "$ts"; then
        echo "warning: private beta catalog proof unavailable" >&2
      fi
    fi
'''


def main():
    path = Path(sys.argv[1])
    body = path.read_bytes()
    if sha256(body).hexdigest() != PREIMAGE or body.count(SETTLE) != 1:
        raise SystemExit("Unexpected retained Publisher settlement shell")
    path.write_bytes(body.replace(SETTLE, SETTLE + FINALIZE, 1))


if __name__ == "__main__":
    main()
