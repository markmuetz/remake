# remake examples

Each example is a self-contained pipeline demonstrating part of the remake
API, in roughly increasing order of complexity:

| Example | Demonstrates |
|---|---|
| `ex1_simple.py` | Two chained rules, no matrix |
| `ex2_matrix.py` | Matrix expansion, fan-in, final report |
| `ex3_uses_scope.py` | `uses` tracking of constants and helper functions |
| `ex4_callable_inputs.py` | Input-spec styles (dict, format-string, callable), matrix inheritance/subsetting |
| `ex5_multifile/` | Rules split across modules, combined in a top-level pipeline file |
| `ex6_tuple_matrix.py` | Tuple-key matrices: pre-filtered combo sequences and mixed scalar/tuple axes |
| `ex7_orchestration_only.py` | Orchestration-only pattern: rules with no inputs/outputs |
| `ex8_zarr_slurm.py` | ZarrStore tokens, callable inputs, per-rule SLURM config |
| `ex9_zarr_region.py` | Optional inputs/outputs: source, region-write and pure side-effect rules |
| `ex10_dynamic_matrix.py` | Dynamic matrices (`@deferrable` + `Defer`), non-cartesian `list[dict]` matrices, dynamic fan-in |
| `ex11_custom_token.py` | A custom `OutputToken` (a sqlite table row) and `--check-outputs` verification |
| `ex12_chained_loop_rules.py` | Loop-generated rules with chained dependencies, `name=`, string `depends_on=` |
| `ex13_rule_factory.py` | Rule factory: one function generating several rules with `name=`, analyser passed through `uses`, no closure shadowing, `add_rules` |
| `ex14_dir_outputs.py` | Directory outputs: a `Dir` token (manifest-based completion, stale-file attribution, `Ensure`), enumerated by `@deferrable` downstream matrices |
| `ex15_config/` | The config cascade: `remake.toml` project file, profiles (`--profile`), `Remake(config=)`, per-rule `config=`, `checksum_outputs`, `remake config` |
| `ex16_diagnostics.py` | `Ensure` on plain files (`min_size`, `checksum`), fail-fast on missing external inputs, and the diagnostics commands: `dag`, `info --failed`, `export-task`, `check-env`, `task-info` resources, and `history` / `history --runs` (per-execution record, rerun reasons) |
| `ex17_list_values.py` | List-valued inputs and outputs: one key naming several paths, formatted per element; a callable spec returning a list |
| `ex18_maintenance/` | Maintenance: `remake verify` (`--outputs`, `--adopt`, `--apply`), `history` and `history --prune`, `metadata_dir` and `[history] keep` in `remake.toml`, and library use with `Remake(project_dir=)` (`run_from_python.py`) |

## Running

remake anchors all paths — a rule's inputs and outputs, *and* the `.remake/`
metadata directory — to the **remakefile's directory**: every command changes
into it first, wherever you invoke from. So copy the examples somewhere
writable, generate the synthetic inputs next to them, and run:

```bash
cp -r /path/to/examples /tmp/remake-examples
cd /tmp/remake-examples
python make_example_data.py ex1  # just the small CSV for this example
remake run  ex1_simple.py        # .remake/ and data/ live here, next to the file
remake info ex1_simple.py
```

To run every example, generate all the inputs with `python make_example_data.py`
first, then use `remake run-all -r .`. The `-r` includes pipelines in subdirectories
such as `ex5_multifile/pipeline.py`, and `-n` shows what would run. Examples
whose imports are missing are skipped.

`remake run /tmp/remake-examples/ex1_simple.py` from anywhere else does the
same thing — `.remake/` and `data/` always land next to the remakefile.
(`ex5_multifile/` is its own pipeline directory, so its state lands in there.)

All the examples in this directory therefore share one `.remake/` store —
which is fine: one store per directory is the model, and the rule names are
unique across the whole set. If you define two *different* rules with the
same name in remakefiles sharing a directory, remake warns that they will
clobber each other's recorded state (causing spurious reruns) — that's a
prompt to rename one or split directories, and it's why every rule here has
a distinct name.

ex1, ex3, ex6, ex7, ex10, ex11, ex12, ex13, ex14, ex15, ex16, ex17 and ex18 need only the stdlib. The rest need
the scientific stack (`xarray netCDF4 h5netcdf zarr dask`, plus pyyaml for
ex4) — install everything in one go with the `examples` extra:

```bash
pip install "remake[examples]"     # or: uv add "remake[examples]"
```

## Why heavy imports live inside rule functions

Most examples `import xarray` (or `csv`, `tarfile`, …) *inside* the rule
function body rather than at the top of the file. This is deliberate:

- **Loading a remakefile stays cheap.** remake imports your pipeline file to
  plan the DAG and to answer `info`, `why`, `ls-tasks`, `run --dry-run`, and
  to submit SLURM jobs — none of which execute your tasks. Keeping
  `import xarray` in the body means that whole class of commands doesn't pay
  the (often multi-second) cost of importing heavy scientific libraries.
- **You can inspect a pipeline without every runtime dependency installed.**
  A login node, a CI job, or a colleague can load, plan and introspect the
  pipeline even when `xarray`/`netCDF4`/`zarr` aren't present — those are only
  needed on the machine that actually runs the task. (Contrast
  `ex9_zarr_region.py`, which imports xarray at *module* level because it
  builds coordinates at definition time — so, unlike the others, it can't even
  be loaded without xarray installed.)
- **Tasks often run in a fresh process anyway.** `multiproc` workers reload
  the remakefile and SLURM array elements are brand-new processes; a
  body-local import is the natural idiom there.

Rule of thumb: import inside the function unless the module genuinely needs the
library at definition time (e.g. building a matrix from a `pandas` date range).

## Seeing reruns

In your writable copy, try changing how [ex1](ex1_simple.py) counts rows.
After the run above, `data/results/summary.txt` says `rows: 21` because it
counts the CSV header. In `summarise`, change `len(lines)` to `len(lines) - 1`.

```bash
remake run -n ex1_simple.py     # only summarise would run
remake run ex1_simple.py        # summary.txt now says "rows: 20"
remake run -n ex1_simple.py     # 0 tasks would run
```

Try the same cycle for each example in the table. Replace `FILE` with the
linked Python file (such as `ex18_maintenance/pipeline.py`). Run the original
once, make one change, preview with `remake run -n FILE` (`--dry-run`), then
run without `-n` to check the result. Keep the metadata between runs.

For ex3, ex4 and ex16, generate the inputs first with
`python make_example_data.py ex3 ex4 ex16`. Only ex4 needs an extra Python
package here (PyYAML).

| Example | Change to try | What to look for |
|---|---|---|
| [ex3](ex3_uses_scope.py) | Change `THRESHOLD` to `0.75`. | All ten `filter_data` tasks and `combine` rerun. The threshold and `normalise` are tracked via `uses`. Editing just a comment leaves the syntax tree unchanged and reruns nothing. |
| [ex4](ex4_callable_inputs.py) | Set `site_a` to `1.10` in `SENSOR_CALIBRATION`. | All nine `calibrate` tasks track the whole lookup table. Their seasonal and annual summaries rerun too. Only `validate_config` stays up to date. |
| [ex6](ex6_tuple_matrix.py) | Add `('miroc', 2010)` to `AVAILABLE`. | One new simulation and two regional tasks appear for that pair. |
| [ex7](ex7_orchestration_only.py) | In `_external_tool_analyse`, replace `analysis of:` with `analysed:`. | The three `analyse` tasks and `postprocess` rerun even without declared outputs. Check `data/orchestrated/summary.txt`. |
| [ex10](ex10_dynamic_matrix.py) | Replace `rng.randint(2, 5)` with `1`. | The preview defers `process_event` until the three `detect_events` tasks run. The new `data/results/event_summary.json` has `n_events` equal to 3. |
| [ex12](ex12_chained_loop_rules.py) | Change `range(32)` to `range(32, 64)` in `generate`. | Follow the sums down the five stages. The value in `data/stage0/alpha.txt` goes from 496 to 1520. |
| [ex13](ex13_rule_factory.py) | Wrap the return value of `Mean.reduce` in `round(...)`. | Only the two `stats_mean` tasks and `summary` rerun. The other analysers share the factory but keep their results. |
| [ex14](ex14_dir_outputs.py) | Replace `rng.randint(2, 4)` with `5`. | The two directories now contain five peaks each. Once their manifests exist, `describe_peak` expands to ten tasks and `data/results/summary14.txt` has ten lines. |
| [ex15](ex15_config/pipeline.py) | Compare `remake config FILE` with `remake --profile thorough config FILE`. | The profile changes `rss_interval` from 0.5 to 0.05. The project file keeps `nproc` at 2. Try `remake --profile thorough run -n FILE` to see that nothing reruns. |
| [ex16](ex16_diagnostics.py) | Run `REMAKE_EX16_FAIL=raise remake run -f ex16_diagnostics.py`, then `remake info ex16_diagnostics.py --failed`. | The forced run fails in `calibrate16`. A normal run retries it and `report16`, leaving `summarise16` alone. |
| [ex17](ex17_list_values.py) | Reverse the two paths in the `halves` input list of `pair_up17`. | The split files are reused. The first line of `data/ex17/summary17.txt` changes from `a1 a2` to `a2 a1`. |
| [ex18](ex18_maintenance/pipeline.py) | Append `5` to `PARTS`. | Only the new part and `join18` run. The total in `ex18_maintenance/data/results/total18.txt` goes from 20 to 35. |

For ex18, check why the final task ran again. Its history shows
`io-changed` because it now reads a fifth input.

```bash
remake history ex18_maintenance/pipeline.py -Q "rule == 'join18'"
```

### Check a missing output

[ex11](ex11_custom_token.py) stores each result in a SQLite row. In the
example copy, remove one row using the `sqlite3` shell and compare the plans.

```bash
remake run ex11_custom_token.py
sqlite3 data/results.db "DELETE FROM stats WHERE key='n2'"
remake run -n ex11_custom_token.py                   # 0 tasks would run
remake run -n ex11_custom_token.py --check-outputs   # only compute[n=2]
remake run ex11_custom_token.py --check-outputs      # restores the row
```

Or ask remake to reconcile the DB with the disk. After running ex1, delete
one of its outputs, then:

```bash
remake verify ex1_simple.py --outputs           # reports the task (exit 1)
remake verify ex1_simple.py --outputs --apply   # marks it pending
remake run ex1_simple.py                        # reruns it and its downstream
```

`remake verify --adopt --apply` does the opposite for an output tree made
outside remake: it records the tasks whose outputs are already complete.

### Resize a pipeline without running it

For these four examples, compare the **tasks** column of `remake info FILE`
before and after the edit. No input data, SLURM jobs or Zarr writes are
needed. Only ex9 needs NumPy, pandas and xarray at import time.

| File | Change to try | Task counts |
|---|---|---|
| [ex2_matrix.py](ex2_matrix.py) | Remove `'bristol'` from `SITES`. | 70 → 47. Two sites each have 11 extracts, 11 processing tasks and one aggregation. There is still one report. |
| [ex5_multifile/pipeline.py](ex5_multifile/pipeline.py) | In [rules_extract.py](ex5_multifile/rules_extract.py), set `YEARS = list(range(2010, 2012))`. | 69 → 15. The second module inherits the smaller matrix, giving six extracts, six processing tasks and three aggregations. |
| [ex8_zarr_slurm.py](ex8_zarr_slurm.py) | Set `YEARS = list(range(2000, 2002))`. | 357 → 21. Eight extracts feed eight anomaly tasks, four model aggregates and one report. |
| [ex9_zarr_region.py](ex9_zarr_region.py) | Set `YEARS = list(range(2000, 2002))`. | 46 → 4. Only `write_year` scales with year count. `create_store` and `log_summary` each run once. |
