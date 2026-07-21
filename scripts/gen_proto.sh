#!/usr/bin/env bash
# Regenerate the committed gRPC stubs from proto/yantra.proto.
set -euo pipefail
cd "$(dirname "$0")/.."
python -m grpc_tools.protoc \
  -I proto \
  --python_out=src/yantra/gen \
  --grpc_python_out=src/yantra/gen \
  proto/yantra.proto
# Fix the generated import so `yantra_pb2_grpc` finds `yantra_pb2` as a
# package-relative import (protoc emits a flat `import yantra_pb2`).
python - <<'PY'
import pathlib
p = pathlib.Path("src/yantra/gen/yantra_pb2_grpc.py")
text = p.read_text()
text = text.replace("import yantra_pb2 as yantra__pb2",
                    "from yantra.gen import yantra_pb2 as yantra__pb2")
p.write_text(text)
PY
echo "generated src/yantra/gen/yantra_pb2.py and yantra_pb2_grpc.py"
