# `top` for Notebooks

Capture a notebook's CPU and memory usage while it runs, then examine results and make figures.
While this was designed for Jupyter Notebooks, it works equally well for Python scripts.

Example figure:

![tests/data/top.png](tests/data/top.png)


## Scripts and Output

- `monitor-top.sh` saves the output of `top` while the notebook runs.
  Output:
    - `<hostname>.top.log`: the saved `top` output, from `monitor-top.sh`.
- `top.py` adds tags from inside the notebook (e.g., the start of a section or the name of a worker process), then loads the saved output and plots it against those tags.
  Output:
    - `top-tags.log`: tags from the notebook, from `top.tag()`.
    - You can also save figures you generate with this script.

Output is saved to `$TOPLOGS_DIR/<run-id>/`, where `TOPLOGS_DIR` defaults to this repo's `toplogs/` folder and `<run-id>` is a value you choose.
If you change `TOPLOGS_DIR`, be sure to set it to the same path in the terminal and in the notebook (before `import top`).

## Usage

The basic steps are:

1. Pick a run ID.
2. Add tag statements to the notebook in spots you want to mark (e.g., top of each section and/or before important cells).
3. Start `monitor-top.sh` in a terminal, then execute the notebook.
   When the notebook is finished, press `Ctrl-C` in the terminal to stop `monitor-top.sh`.
4. Examine results and make figures.

### 1. Pick a Run ID

Pick a run ID and use the same one in every step.
Use `/` to create subdirectories, useful for organizing different runs of the same notebook.

```
RUN_ID="my-notebook/first-try"
```

### 2. Add Tags to the Notebook

First, add setup to the top of the notebook:

```python
import os
import sys

# Make `top.py` importable. Adjust the path to where you cloned this repo:
sys.path.append(f"{os.getenv('HOME')}/top-for-notebooks")
import top

RUN_ID = <copy value from above>
```

Then you can assign names to process IDs and add tagging statements to spots in the notebook you want identified (e.g., top of each section and/or before important cells).
Examples are given below.

It's recommended to put `top.tag(run_id=RUN_ID, time="start-run")` and `top.tag(run_id=RUN_ID, time="end-run")` at the top and bottom of the notebook.
`top.py` will use those markers to calculate total run time.

If you use `"NODENAME"` and/or `"PID"` in `pid_name`, they will be replaced with the host name and process ID respectively.
Don't use a plain integer since that's indistinguishable from a standard process ID.

```python
# Tag start of notebook, name the main process ID, and capture the machine's CPU count.
top.tag(run_id=RUN_ID, time="start-run", pid_name="main-process", nproc=os.cpu_count())

# Tag another spot in the notebook.
top.tag(run_id=RUN_ID, time="<name this spot>")

# Name multiprocessing child processes by passing initializer and args to the Pool.
multiprocessing.Pool(initializer=top.init_worker, initargs=("PID-worker", RUN_ID))

# Name Dask child processes using top.init_dask_worker (after creating client=distributed.Client()).
top.init_dask_worker(client, pid_name="PID-worker", run_id=RUN_ID)

# Tag the end of the notebook.
top.tag(run_id=RUN_ID, time="end-run")
```

### 3. Capture `top` Output While Running the Notebook

**3a.** In a separate terminal on the same machine, start `monitor-top.sh`:

```bash
# Script options.
bash monitor-top.sh -h

# Capture top output for processes owned by your user every 2 seconds.
RUN_ID=<copy value from above>
bash monitor-top.sh -r $RUN_ID -u -s 2
```

**3b.** Execute the notebook.

**3c.** When the notebook is done, press `Ctrl-C` in the terminal to stop `monitor-top.sh`.

### 4. Examine Results and Make Figures

In a python prompt (e.g., Jupyter Console or a notebook, since they can display figures), load and explore the output.
Following are examples.

```python
# List run IDs saved in $TOPLOGS_DIR.
top.list_run_ids()

# Load the output for your run ID, restricting to processes you named.
tl = top.load_top_output(run_id=RUN_ID, named_pids_only=True)

# Create and save a figure.
fig = tl.plot_overview()
fig.savefig(tl.base_dir / "top.png")

# Create a figure restricted to the time range between two tags (here, "<name this spot>" and "end-run").
tlp = tl.filter_by_time(tl.time_tags["<name this spot>"].log_time, tl.time_tags["end-run"].log_time)
fig = tlp.plot_overview()

# Explore the output.
sdf, pdf = tl.summary_df, tl.pids_df  # whole-system stats and per-process stats
sdf.load_avg_1m.max()
sdf.avail_GiB.max() - sdf.avail_GiB.min()  # memory used during the run
pdf.between_time("18:33:45", "18:34:30")  # filter to a time range
```
