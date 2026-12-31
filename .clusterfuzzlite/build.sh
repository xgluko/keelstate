#!/bin/bash -eu
cd "$SRC/keelstate"
pyinstaller --distpath "$OUT" --onefile --name owner_fuzzer.pkg \
  --paths "$SRC/keelstate/lib" fuzz/owner_fuzzer.py

cat > "$OUT/owner_fuzzer" <<'WRAPPER'
#!/bin/sh
# LLVMFuzzerTestOneInput for fuzzer detection.
this_dir=$(dirname "$0")
exec "$this_dir/owner_fuzzer.pkg" "$@"
WRAPPER
chmod +x "$OUT/owner_fuzzer"

python3 - "$OUT/owner_fuzzer_seed_corpus.zip" <<'PY'
import sys, zipfile
with zipfile.ZipFile(sys.argv[1], "w") as z:
    z.writestr("owner.json", '{"epoch": 1, "owner": "host-a"}')
    z.writestr("empty.json", "{}")
    z.writestr("invalid.json", "{")
PY
