#!/bin/bash -eu
cd "$SRC/keelstate"
# pitr_lib imports cryptography (AESGCM); install the same hash-pinned versions CI uses.
python3 -m pip install --require-hashes -r .github/locks/ci.txt

build_target() {
  local name="$1"
  local script="$2"
  pyinstaller --distpath "$OUT" --onefile --name "${name}.pkg"     --paths "$SRC/keelstate/lib" "$script"
  cat > "$OUT/$name" <<WRAPPER
#!/bin/sh
# LLVMFuzzerTestOneInput for fuzzer detection.
this_dir=\$(dirname "\$0")
exec "\$this_dir/${name}.pkg" "\$@"
WRAPPER
  chmod +x "$OUT/$name"
}

build_target owner_fuzzer fuzz/owner_fuzzer.py
build_target s3_url_and_xml_fuzzer fuzz/s3_url_and_xml_fuzzer.py
build_target sqlite_wal_fuzzer fuzz/sqlite_wal_fuzzer.py
build_target pitr_manifest_fuzzer fuzz/pitr_manifest_fuzzer.py

python3 - "$OUT" <<'PY'
import os, sys, zipfile
out = sys.argv[1]

with zipfile.ZipFile(os.path.join(out, "owner_fuzzer_seed_corpus.zip"), "w") as z:
    z.writestr("owner.json", '{"epoch": 1, "owner": "host-a"}')
    z.writestr("empty.json", "{}")
    z.writestr("array.json", "[]")
    z.writestr("invalid.json", "{")

with zipfile.ZipFile(os.path.join(out, "s3_url_and_xml_fuzzer_seed_corpus.zip"), "w") as z:
    z.writestr("url.txt", "s3://my-bucket/grail/v1")
    z.writestr("traversal.txt", "../escape")
    z.writestr("list.xml", "<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>a/b.json</Key></Contents></ListBucketResult>")

with zipfile.ZipFile(os.path.join(out, "sqlite_wal_fuzzer_seed_corpus.zip"), "w") as z:
    z.writestr("wal_magic.bin", b"\x37\x7f\x06\x82" + b"\x00" * 60)
    z.writestr("enc_magic.bin", b"GSL1" + b"\x00" * 40)

with zipfile.ZipFile(os.path.join(out, "pitr_manifest_fuzzer_seed_corpus.zip"), "w") as z:
    z.writestr("normal.txt", "dir/file.txt")
    z.writestr("dotdot_name.txt", "..notes")
    z.writestr("traversal.txt", "../etc/passwd")
PY
