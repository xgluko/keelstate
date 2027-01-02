# Shared README source

All Keelstate implementations use the same README text and the same infographics. This folder is the single source:

- `template.md`: shared parts (intro, dashboard slot, how it works, features, measured results, Rust vs Python speed, cost model, status, documentation, license).
- `impl/<name>.md`: the short block for one implementation: install/build, usage differences and known gaps. Names: `python`, `rust`, `verus`, `blood`, `rattle`, `bend`.
- `assets/`: shared infographics (desktop and mobile PNG at 2x, plus SVG sources).
- `generate.py`: renders `README.md` for one repository.

In `template.md`, the section between `<!-- if:blood -->` and `<!-- else -->` appears only in the Blood README; the section between `<!-- else -->` and `<!-- endif -->` appears in every other implementation. Each marker is on its own line. The Blood images are copied only to the Blood repository.

Regenerate the Blood images after updating the dashboard (requires Pillow and Chrome or Chromium):

```bash
python3 docs/shared-readme/render_blood_vs_rust.py
```

## Placeholders

| Placeholder | Meaning |
|---|---|
| `{{DASHBOARD}}` | Replaced by the dashboard block already present in the target README, between `<!-- keelstate-dashboard:start -->` and `<!-- keelstate-dashboard:end -->`, byte for byte. Empty if the target has none. |
| `{{IMPL_BLOCK}}`, `{{IMPL_HEADING}}`, `{{TITLE_SUFFIX}}` | From the chosen implementation. |
| `{{PY}}` | Empty in `xgluko/keelstate`; `https://github.com/xgluko/keelstate/blob/main/` elsewhere, so documentation links resolve. |
| `{{ASSET}}` | `docs/shared-readme/assets/` in `xgluko/keelstate`; `docs/assets/` elsewhere (copies made by `--copy-assets`). `--shared-images` uses `https://raw.githubusercontent.com/xgluko/keelstate/main/docs/shared-readme/assets/` instead, once those files are on `main`. |

## Regenerate

From a checkout of `xgluko/keelstate`:

```bash
python3 docs/shared-readme/generate.py --impl python --repo .
python3 docs/shared-readme/generate.py --impl rust  --repo ../keelstate-rs --copy-assets
python3 docs/shared-readme/generate.py --impl blood --repo ../keelstate-blood --copy-assets
python3 docs/shared-readme/generate.py --impl verus --repo ../keelstate-verus --copy-assets
python3 docs/shared-readme/generate.py --impl rattle --repo ../keelstate-rattle --copy-assets
python3 docs/shared-readme/generate.py --impl bend --repo ../keelstate-bend --copy-assets
```

Add `--check` to fail if a README differs from the generated output. Edit `template.md` or `impl/<name>.md`, never the generated README, then regenerate every repository.

The dashboard block is maintained by the dashboard generator. Regenerating a README keeps whatever dashboard block the target README already has, including its image paths.

## Rules for implementation blocks

Partial ports must say plainly what does not work yet, so the shared text never claims features they lack. The Rust block links to Python and gives the Rust advantage numbers; the Blood block links to Rust and gives the Blood vs Rust comparison.
