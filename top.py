import datetime
import os
import re
import shutil
from pathlib import Path
from typing import TYPE_CHECKING

import attrs
import dateutil.parser
import matplotlib as mpl
import pandas as pd
from matplotlib import pyplot as plt

if TYPE_CHECKING:
    import distributed

DLOGS = Path(os.getenv("TOPLOGS_DIR", Path(__file__).resolve().parent / "toplogs"))
FTOPLOG = "top.log"
FTOPTAGS = "top-tags.log"
DATE_FORMAT = "%Y/%m/%d %H:%M:%S %Z"


def _now(*, parse_time: str | None = None):
    if parse_time:
        return pd.Timestamp(dateutil.parser.parse(parse_time))
    return datetime.datetime.now(datetime.timezone.utc).strftime(DATE_FORMAT)


def _check_for_empty_directory(mydir: Path):
    contents = list(mydir.iterdir())

    if len(contents) > 0:
        delete = input(f"{mydir} is not empty. Enter 's' to show contents or 'y' to empty it: ")

        if delete == "s":
            print([str(obj.relative_to(mydir)) for obj in contents])
            delete = input("Enter 'y' to empty it: ")

        if delete == "y":
            for obj in contents:
                if obj.is_file() or obj.is_symlink():
                    obj.unlink()
                else:
                    shutil.rmtree(obj)


def DTOPLOG(run_id: str):
    if not DLOGS.is_dir():
        raise FileNotFoundError(f"TOPLOGS_DIR does not exist: {DLOGS}")
    return DLOGS / run_id


def init_dir(run_id: str):
    mydir = DTOPLOG(run_id)
    mydir.mkdir(parents=True, exist_ok=True)
    _check_for_empty_directory(mydir)


_colors = mpl.colormaps["tab20"].colors + mpl.colormaps["tab20b"].colors
COLORS = _colors[::4] + _colors[1::4] + _colors[2::4] + _colors[3::4]


def _get_pid_name(pid_name: str) -> str:
    return pid_name.replace("NODENAME", os.uname().nodename).replace("PID", str(os.getpid()))


def tag(
    *,
    run_id: str,
    time: str | None = None,
    pid_name: str | None = None,
    nproc: int | None = None,
    fout: str | Path | None = None,
    flush: bool = True,
):
    if fout is None:
        fout = DTOPLOG(run_id) / FTOPTAGS
    fout = Path(fout)
    fout.parent.mkdir(exist_ok=True, parents=True)
    if time:
        _log_now(msg=f"[time_tag={time}]", fout=fout, flush=flush)
    if pid_name:
        name = _get_pid_name(pid_name)
        _log_now(msg=f"[pid={os.getpid()},name={name}]", fout=fout, flush=flush)
    if nproc:
        _log_now(msg=f"[nproc={nproc}]", fout=fout, flush=flush)


def init_worker(pid_name: str, run_id: str):
    """Tag a worker process with a name; for use as a multiprocessing.Pool initializer.

    Takes positional arguments so it can be passed with `initargs`, e.g.,
    `multiprocessing.Pool(initializer=top.init_worker, initargs=("NODENAME-pPID", RUN_ID))`.
    """
    tag(pid_name=pid_name, run_id=run_id)


def init_dask_worker(client: "distributed.Client", *, pid_name: str, run_id: str):
    from distributed import WorkerPlugin

    class InitDaskWorker(WorkerPlugin):
        def __init__(self, *args, **kwargs):
            # self.args = args  # your initargs here
            self.pid_name = pid_name
            self.run_id = run_id

        def setup(self, worker):
            # runs on each worker at startup — equivalent to `initializer(*initargs)`
            # pass
            name = self.pid_name.replace("NODENAME", os.uname().nodename).replace("PID", str(os.getpid()))
            tag(pid_name=name, run_id=self.run_id)

    client.register_plugin(InitDaskWorker(pid_name=pid_name, run_id=run_id))


def _log_now(*, msg: str, fout: str | Path | None = None, flush: bool = True):
    my_msg = f"{_now()} | {msg}\n"
    if fout:
        with open(fout, "a") as f:
            f.write(my_msg)
            if flush:
                f.flush()
    else:
        print(my_msg, end="", flush=flush)


def load_top_output(
    *,
    run_id: str = str(),
    toptxt_file: str | Path | None = None,
    named_pids_only: bool = False,
    pid_names: dict[int, str] = dict(),
    scrape_logs_for_names: bool = True,
    toptxt_dir: Path | None = None,
) -> "_TopLog":
    """Parse `top` output from a text file and return it as a `_TopLog`.

    Parameters
    ----------
    toptxt_file : str or Path
        Name or path to the file containing `top` output. If `toptxt_dir` is not None, this should be
        relative to it. Otherwise, this may be an absolute path or relative to the current working directory.
    run_id : str (optional)
        ID for this output. Used to label figures.
    pid_names : dict[int, str] (optional)
        Mapping of PID numbers to names.
    scrape_logs_for_pid_names : bool
        Whether to search through the files in `toptxt_dir` looking for PID names.
    toptxt_dir: Path (optional)
        Path to the directory containing `toptxt_file`. If None, this will be the parent of `toptxt_file`.

    Returns
    -------
    TopLog
        The `top` output loaded as a `TopLog`.
    """
    toplog = _TopLog._from_txt_file(
        run_id=run_id,
        toptxt_file=toptxt_file,
        toptxt_dir=toptxt_dir,
        pid_names=pid_names,
        named_pids_only=named_pids_only,
        scrape_logs_for_names=scrape_logs_for_names,
    )
    return toplog


def list_run_ids() -> list[str]:
    flogs = sorted(Path(DLOGS).rglob(FTOPLOG))
    return [str(f.parent.relative_to(DLOGS)) for f in flogs]


@attrs.define(kw_only=True)
class _TopLog:
    base_dir: Path = attrs.field(default=DTOPLOG)
    paths: list[Path] = attrs.field(factory=list)
    file_path: Path = attrs.field(default=None)
    nproc: int | None = attrs.field(default=None)
    run_id: str = attrs.field(factory=str)
    summary_df: pd.DataFrame | None = attrs.field(default=None)
    pids_df: pd.DataFrame | None = attrs.field(default=None)
    pid_names: dict = attrs.field(factory=dict)
    pid_jobs: dict = attrs.field(factory=dict)
    pid_zorders: dict = attrs.field(factory=dict)
    pid_starts: dict = attrs.field(factory=dict)
    pid_ends: dict = attrs.field(factory=dict)
    job_colors: dict = attrs.field(factory=dict)
    host_colors: dict = attrs.field(factory=dict)
    time_tags: dict[str, "_TimeTag"] = attrs.field(factory=dict)
    default_color: str = attrs.field(default="0.75")

    @classmethod
    def _scrape_logs_for_names(
        cls,
        logs_dir: Path | str,
    ) -> dict[str : dict[int | pd.Timestamp : str]]:
        """Map PIDs to their names by scraping files in logs_dir."""
        pid_names, time_tags, nproc = {}, {}, 0
        for logfile in Path(logs_dir).iterdir():
            # if not logfile.is_file() or logfile.name.endswith(".sh.log"):
            if not logfile.is_file() or logfile.suffix == ".png":
                continue

            # my_pid_names, my_time_tags = _TopLog._regex_log_for_names(logfile)
            # pid_names.update(my_pid_names)
            # time_tags.update(my_time_tags)

            with open(logfile) as fin:
                for line in fin:
                    pid_names.update(cls.regex_for_name(line, which="pid"))
                    time_tags.update(cls.regex_for_name(line, which="time"))
                    nproc = cls.regex_for_name(line, which="nproc") or nproc

        return {"pid_names": pid_names, "time_tags": time_tags, "nproc": nproc}

    @staticmethod
    def regex_for_name(line: str, which: str = "pid") -> dict | int | None:
        pid_re = r"\[pid=([0-9]+),name=(.+)\]"
        time_re = r"\[(time_tag|tag_name)=(.+)\]"  # tag_name is deprecated
        nproc_re = r"\[nproc=([0-9]+)\]"

        if which.lower() == "pid":
            pid_match = re.search(pid_re, line)
            if pid_match:
                return {int(pid_match.group(1)): pid_match.group(2)}
            return {}

        if which.lower() == "time":
            time_match = re.search(time_re, line)
            if time_match:
                return {_now(parse_time=line.split(" | ")[0]): time_match.group(2)}
            return {}

        if which.lower() == "nproc":
            nproc_match = re.search(nproc_re, line)
            if nproc_match:
                return int(nproc_match.group(1))

    @classmethod
    def _from_txt_file(
        cls,
        *,
        run_id: str = str(),
        toptxt_file: str | Path | None = None,
        pid_names: dict[int, str] = dict(),
        named_pids_only: bool = False,
        scrape_logs_for_names: bool = True,
        toptxt_dir: Path | None = None,
    ) -> "_TopLog":
        # if toptxt_dir:
        #     file_path = toptxt_dir / toptxt_file if toptxt_file else toptxt_dir / FTOPLOG
        # else:
        #     file_path = DTOPLOG(run_id) / toptxt_file or DTOPLOG(run_id) / FTOPLOG
        # toplog = cls(file_path=file_path, run_id=run_id)
        # toplog.summary_df, toplog.pids_df = toplog._create_dfs(toplog._parse_toptxt())

        if toptxt_file:
            toplog = cls(base_dir=Path(toptxt_file).parent, paths=[Path(toptxt_file)], run_id=run_id)
        else:
            toplog = cls(
                base_dir=DTOPLOG(run_id), paths=sorted(DTOPLOG(run_id).glob(f"*{FTOPLOG}")), run_id=run_id
            )
        dfs = zip(*[cls(file_path=f, run_id=run_id)._create_dfs() for f in toplog.paths])

        toplog.summary_df, toplog.pids_df = [pd.concat(df).sort_index() for df in dfs]
        toplog.summary_df["delta_time"] = toplog.summary_df.index - toplog.summary_df.index.min()
        toplog.pids_df["delta_time"] = toplog.pids_df.index - toplog.pids_df.index.min()

        colors = (color for color in COLORS * 1000)

        if "host" in toplog.summary_df.columns:
            toplog.host_colors = {host: next(colors) for host in toplog.summary_df.host.unique()}

        # pid names, job names, time tags
        logs_pid_names, log_time_tags = {}, {}
        if scrape_logs_for_names:
            names = cls._scrape_logs_for_names(toplog.base_dir)
            logs_pid_names.update(names["pid_names"])
            log_time_tags.update(names["time_tags"])
            toplog.nproc = names["nproc"]
        logs_pid_names.update(**pid_names)
        logs_pid_names.update({pid: f"{pid}" for pid in toplog.pids_df.PID.unique() if pid not in logs_pid_names})
        toplog.pid_names = {pid: logs_pid_names[pid] for pid in sorted(logs_pid_names)}
        toplog.pid_jobs = {pid: name.split("-")[0] for pid, name in toplog.pid_names.items()}
        toplog.pids_df.insert(0, "pid_name", toplog.pids_df.PID.map(toplog.pid_names))
        toplog.pids_df.insert(0, "job_name", toplog.pids_df.PID.map(toplog.pid_jobs))

        if named_pids_only:
            toplog = toplog.filter_by_query(named_pids=True)

        # pid_zorders
        pidgrps = toplog.pids_df.reset_index().groupby("PID")
        start, end = pidgrps.time.min(), pidgrps.time.max()
        ordered_pids = (end - start).sort_values(ascending=False).index.unique().tolist()
        toplog.pid_zorders = {pid: ordered_pids.index(pid) for pid in pidgrps.groups.keys()}
        toplog.pid_starts, toplog.pid_ends = start.to_dict(), end.to_dict()

        # job_colors
        toplog.job_colors = {job: next(colors) for job in toplog.pids_df.job_name.unique()}

        # more time tags
        if "time_tag" in toplog.summary_df.columns:
            time_tags = toplog.summary_df.query("time_tag != ''").time_tag.items()
            log_time_tags.update({time: tag for time, tag in time_tags})
            del toplog.summary_df["time_tag"]
        if "start-run" not in log_time_tags.values():  # [TODO] fix this hack
            log_time_tags[toplog.summary_df.index.min()] = "start-run"
        if "end-run" not in log_time_tags.values():  # [TODO] fix this hack
            log_time_tags[toplog.summary_df.index.max()] = "end-run"
        # [TODO] clean this up.
        sorted_time_tags = sorted(log_time_tags)
        tags_time_delta = [
            sorted_time_tags[i + 1] - sorted_time_tags[i] for i in range(len(sorted_time_tags) - 1)
        ] + [sorted_time_tags[-1] - sorted_time_tags[-1]]
        tags_idxs = [toplog.summary_df.index.searchsorted(t) for t in sorted_time_tags]
        tags_top_time = [
            (toplog.summary_df.index[idx] if idx < len(toplog.summary_df.index) else toplog.summary_df.index[-1])
            for idx in tags_idxs
        ]
        toplog.time_tags = {
            log_time_tags[log_time]: _TimeTag(
                name=log_time_tags[log_time],
                time=top_time,
                log_time=log_time,
                time_delta=time_delta,
                color=next(colors),
            )
            for log_time, time_delta, top_time in zip(sorted_time_tags, tags_time_delta, tags_top_time)
        }
        toplog.summary_df.insert(0, "time_tag", toplog.summary_df.index.map(log_time_tags).fillna(""))
        # toplog.summary_df.loc[toplog.summary_df.time_tag.duplicated().index.duplicated(), "time_tag"] = ""

        return toplog

    def _parse_toptxt(self):
        line_batch, regexed_batches = [], []
        with open(self.file_path, "r") as fin:
            for line in fin:
                if line.startswith("----") and len(line_batch) > 0:
                    regexed_batches.append(self._regex_top_line_batch(line_batch))
                    line_batch = []
                line_batch.append(line.removeprefix("----").rstrip("\n").strip())
            regexed_batches.append(self._regex_top_line_batch(line_batch))
        return regexed_batches

    def _regex_top_line_batch(self, line_batch: list[str]) -> tuple[dict, dict]:
        """Parse a batch of lines representing one dump of top."""
        if len(line_batch) < 7:
            # print(f"Warning: Skipping incomplete line batch. {line_batch}")
            return dict(), dict()

        # line 0
        batch_tag = line_batch[0]

        # line 1
        # date_format = "%Y/%m/%d %H:%M:%S %Z"
        # batch_time = datetime.strptime(line_batch[1], date_format)
        tzinfos = {"PDT": -7 * 3600}
        batch_time = dateutil.parser.parse(line_batch[1], tzinfos=tzinfos).astimezone(datetime.timezone.utc)

        # line 2
        load_match = re.search(r"(load average: )(.+)$", line_batch[2])
        # load_avg = tuple(float(num) for num in load_match.group(2).split(", "))
        load = {f"load_avg_{t}": float(v) for t, v in zip(["1m", "5m", "15m"], load_match.group(2).split(", "))}

        # line 4
        cpu, line = line_batch[4].split(":")
        cpu_dict = {f"{cpu}_{item.split()[1]}": float(item.split()[0]) for item in line.split(",")}

        # lines 5-6
        ram_units = re.search(r"^(.+)( Mem )", line_batch[5]).group(1)
        mem_total = float(re.search(r"([0-9]+\.[0-9]+)( total)", line_batch[5]).group(1))
        mem_free = float(re.search(r"([0-9]+\.[0-9]+)( free)", line_batch[5]).group(1))
        mem_used = float(re.search(r"([0-9]+\.[0-9]+)( used)", line_batch[5]).group(1))
        mem_avail = float(re.search(r"([0-9]+\.[0-9]+)( avail Mem)$", line_batch[6]).group(1))

        # summary df
        mem_names = [f"{s}_{ram_units}" for s in ["total", "free", "used", "avail"]]
        columns = [*load.keys(), *cpu_dict.keys(), *mem_names, "time"]
        data = [*load.values(), *cpu_dict.values(), mem_total, mem_free, mem_used, mem_avail, batch_time]
        if batch_tag:
            columns, data = ["time_tag"] + columns, [batch_tag] + data
        summary_dict = dict(zip(columns, data))
        if len(line_batch) < 10:
            return summary_dict, dict()

        # pid df, lines 8+
        pids_colnames = line_batch[8].split()
        pids_data = list(zip(*[line.split() for line in line_batch[9:]]))
        pids_dict = dict(zip(pids_colnames, pids_data))
        pids_dict["time"] = tuple([batch_time] * len(pids_data[0]))

        return summary_dict, pids_dict

    def _create_dfs(self):
        regexed_batches = self._parse_toptxt()
        summary_df, pids_df = [pd.DataFrame(dicts) for dicts in zip(*regexed_batches)]

        pids_df = pids_df.explode(pids_df.columns.to_list(), ignore_index=True)

        for df in [summary_df, pids_df]:
            df["delta_time"] = df.time - df.time.min()
            df.dropna(axis=0, how="all", inplace=True)
            df.dropna(axis=1, how="all", inplace=True)

        fname = self.file_path.name.removesuffix(FTOPLOG).strip(".-_")
        if fname:
            summary_df.insert(0, "host", fname)

        if "time_tag" in summary_df.columns:
            summary_df["time_tag"] = summary_df["time_tag"].fillna("")

        for c in ["VIRT", "RES", "SHR"]:
            units = pids_df[c].str[-1].unique()
            if len(units) > 1:
                continue
            pids_df[c] = pids_df[c].str.strip(units[0]).astype(float)
            pids_df = pids_df.rename(columns={c: c + units[0]})
        dtype_map = {
            **{c: int for c in ["PID", "PR", "NI"]},
            **{c: float for c in ["%CPU", "%MEM"]},
        }
        pids_df = pids_df.astype({c: dtype_map.get(c) for c in pids_df.columns if c in dtype_map})

        summary_df = summary_df.sort_values("time").set_index("time")
        pids_df = pids_df.sort_values(["time", "PID"]).set_index("time")
        return summary_df, pids_df

    def filter_by_time(
        self,
        begin,
        end,
        *,
        time_tags: dict | None = None,
        summary_df: pd.DataFrame | None = None,
        pids_df: pd.DataFrame | None = None,
    ) -> "_TopLog":
        if time_tags is None:
            time_tags = {
                name: tag for name, tag in self.time_tags.items() if (tag.time >= begin) and (tag.time <= end)
            }

        if summary_df is None:
            summary_df = self.summary_df.loc[(self.summary_df.index >= begin) & (self.summary_df.index <= end)]

        if pids_df is None:
            pids_df = self.pids_df.loc[(self.pids_df.index >= begin) & (self.pids_df.index <= end)]

        return attrs.evolve(self, time_tags=time_tags, summary_df=summary_df, pids_df=pids_df)

    def filter_by_tag(self, *, begin: str | None = None, end: str | None = None) -> "_TopLog":
        begin_ = self.time_tags.get(begin) or self.summary_df.reset_index().iloc[0]
        end_ = self.time_tags.get(end) or self.summary_df.reset_index().iloc[-1]
        return self.filter_by_time(begin_.time, end_.time)

    def filter_by_query(
        self, summary_query: str | None = None, pids_query: str | None = None, named_pids: bool = False
    ) -> "_TopLog":
        new_pids_df = self.pids_df.query(pids_query) if pids_query else self.pids_df
        if named_pids:
            # [TODO] pid_names, etc. is not being updated. A class for PIDs or jobs would be helpful.
            named_pids = (pid for pid, name in self.pid_names.items() if not name.isdigit())
            new_pids_df = new_pids_df.query("PID in @named_pids")

        new_summary_df = self.summary_df.query(summary_query) if summary_query else self.summary_df

        begin_time = min(new_summary_df.iloc[0].name, new_pids_df.iloc[0].name)
        end_time = max(new_summary_df.iloc[-1].name, new_pids_df.iloc[-1].name)
        return self.filter_by_time(begin_time, end_time, summary_df=new_summary_df, pids_df=new_pids_df)

    def plot_overview(
        self, *, between_time: tuple[str, str] | None = None, save: bool = False, title: str | None = None
    ) -> mpl.figure.Figure:
        """Create a summary figure visualizing top output."""
        assert self.summary_df.index.name == "time"  # relying on this index

        gridspec_kw = dict(top=0.92, right=0.8, hspace=0.08, height_ratios=[1, 1, 1, 2, 2])
        fig, axs = plt.subplots(5, sharex=True, gridspec_kw=gridspec_kw, figsize=(14, 8))
        ycols_axs = dict(zip(["load_avg_1m", "%Cpu(s)_wa", "avail_GiB", "%CPU", "RESg"], axs))
        # gridspec_kw = dict(top=0.92, hspace=0.08, height_ratios=[2, 2])
        # fig, axs = plt.subplots(2, sharex=True, gridspec_kw=gridspec_kw, figsize=(10, 4))
        # ycols_axs = dict(zip(["%CPU", "RESg"], axs))

        # plot
        my_summary = self.summary_df.between_time(*between_time) if between_time else self.summary_df
        for y, ax in ycols_axs.items():
            if y in ["load_avg_1m", "%Cpu(s)_wa", "avail_GiB"]:
                if self.host_colors:
                    for host, sdf in my_summary.groupby("host"):
                        self._plot_summary(sdf, y=y, ax=ax, label=f"{host} Total", color=self.host_colors[host])
                else:
                    self._plot_summary(my_summary, y=y, ax=ax)
                if y == "load_avg_1m" and self.nproc:
                    ax.axhline(
                        self.nproc, label=f"nproc = {self.nproc}", linestyle="-", linewidth=1, color="tab:gray"
                    )
            elif y == "%CPU":
                self._plot_pids(groupby="PID", y=y, ax=ax, between_time=between_time)
            elif y == "RESg":
                self._plot_pids(groupby="PID", y=y, ax=ax, between_time=between_time)
        time_tags_legend = self._plot_time_tags(axs)

        time0 = my_summary.index[0]  # take date and timezone from first row
        self._make_legend(ycols_axs.values(), time_tags_legend)
        self._format_axes(ycols_axs, xlabel=f"{self.summary_df.index.name} ({time0.tzname()})")
        fig.suptitle(f"{self.run_id} ({time0.date()})")
        if save:
            fig_path = self.base_dir / "top.png"
            fig.savefig(fig_path)
            print(f"figure saved to {fig_path}")
        plt.show(block=False)
        return fig

    def _plot_summary(self, my_summary, *, y, ax, label="Total", color="tab:gray"):
        kwargs = dict(color=color, label=label, linestyle="-", linewidth=1, marker="o", markersize=2)
        ax.plot(my_summary.index, my_summary[y], **kwargs)

        self._plot_summary_refs(y, my_summary, ax)

        time0, ref0 = my_summary.iloc[0], self.summary_df.iloc[0].name
        self._plot_start_end(start=time0.name, ref_time=ref0, y=time0[y], ax=ax, color=color)

        timen, refn = my_summary.iloc[-1], self.summary_df.iloc[-1].name
        self._plot_start_end(end=timen.name, ref_time=refn, y=timen[y], ax=ax, color=color)

    def _plot_summary_refs(self, y: str, my_summary: pd.DataFrame, ax: plt.Axes):
        kwargs = dict(color="0.5", linestyle="dotted")

        if not y.startswith("avail"):
            # if y.startswith("load_avg"):
            # this is meaningless. need to both interpolate over time and throw out gaps before "restart"s.
            # avg_cpu = my_summary[y].mean()
            # ax.axhline(avg_cpu, label=f"mean over x = {avg_cpu:.2f}%", **kwargs)
            return

        # elif y.startswith("avail"):  # assume this for now
        total_GiB = my_summary.total_GiB.unique().squeeze()
        ax.axhline(total_GiB, **kwargs)

        maxg = my_summary.used_GiB.max()
        max_used_GiB = my_summary.loc[my_summary.used_GiB == maxg, "used_GiB"]
        ax.vlines(max_used_GiB.index, total_GiB - max_used_GiB, total_GiB, **kwargs)
        ax.annotate(
            text=maxg,
            xy=(max_used_GiB.index[0], total_GiB - (max_used_GiB.iloc[0] / 2)),
            # annotation_clip=False,
            fontweight="bold",
            horizontalalignment="center",
        )

    def _plot_pids(self, *, groupby, y, ax, between_time=None):
        my_pid_stats = self.pids_df.between_time(*between_time) if between_time else self.pids_df
        groups = my_pid_stats.groupby(groupby)

        for pid, pid_name in self.pid_names.items():
            job_name = self.pid_jobs[pid]
            try:
                if groupby == "PID":
                    group_name, group = pid_name, groups.get_group(pid)
                elif groupby == "job_name":
                    group_name, group = (
                        job_name,
                        groups.get_group(job_name).groupby(level=0)[[y]].sum(),
                    )
            except KeyError:
                continue
            kwargs = dict(color=self.job_colors[job_name], zorder=self.pid_zorders[pid])
            self._plot_group(group_name, group, y=y, ax=ax, **kwargs)

            kwargs.update(zorder=self.pid_zorders[pid] + len(self.pid_zorders))
            time0, ref0 = group.iloc[0], self.pid_starts[pid]
            self._plot_start_end(start=time0.name, ref_time=ref0, y=time0[y], ax=ax, **kwargs)
            timen, refn = group.iloc[-1], self.pid_ends[pid]
            self._plot_start_end(end=timen.name, ref_time=refn, y=timen[y], ax=ax, **kwargs)

    @staticmethod
    def _plot_group(group_name, group, *, y, ax, **kwargs):
        linestyle = ":" if group_name.endswith("-worker") else "-"
        mykwargs = dict(
            alpha=0.75,
            label=group_name,
            marker="o",
            markersize=2,
            linestyle=linestyle,
            linewidth=1,
        )
        mykwargs.update(kwargs)
        ax.plot(group.index, group[y], **mykwargs)

    def _plot_start_end(self, *, y, ax, ref_time, start=None, end=None, **kwargs):
        if not (ref_time == start or ref_time == end):
            return
        mykwargs = dict(
            label="_",
            alpha=1,
            marker=">" if start else "s",
            # markeredgewidth=2,
            markerfacecolor="w",
            markersize=6,
        )
        mykwargs.update(kwargs)
        ax.plot(start or end, y, **mykwargs)

    def _plot_time_tags(self, axs: list[plt.Axes]) -> dict[dict]:
        def _label(tag):
            if (seconds := tag.time_delta.seconds) < 60:
                _delta = f"{seconds} sec"
            elif (minutes := seconds / 60) < 60:
                _delta = f"{minutes:.1f} min"
            else:
                _delta = f"{minutes / 60:.1f} hrs"

            delta = f"{days} days {_delta}" if (days := tag.time_delta.days) > 0 else _delta

            if tag.name == "Total":
                return f"{delta} {tag.name}"
            return f"{tag.name} ({delta})"

        for ax in axs:
            vlines = {
                _label(tag): ax.axvline(tag.time, color=tag.color, linewidth=1, zorder=-1)
                for tag in self.time_tags.values()
            }

        # add total time for the legend
        first_tag, last_tag = list(self.time_tags.values())[0], list(self.time_tags.values())[-1]
        total = _label(attrs.evolve(last_tag, name="Total", time_delta=last_tag.log_time - first_tag.log_time))
        vlines[total] = self._empty_legend_patch
        # ax.legend(*zip(*vlines), loc="upper left", bbox_to_anchor=(1.01, 1.1), title="time_tags")
        # return dict(time_tags={h: l for h, l in vlines})
        return {"Time Tags": vlines}

    def _make_legend(self, axs: list[plt.Axes], extra_legend: dict[dict]):
        legends = {}
        for ax in axs:
            handles, labels = ax.get_legend_handles_labels()
            title = "System" if any("Total" in l for l in labels) else "Processes"
            legend_items = dict(zip(labels, handles))  # remove duplicate labels
            legends.update({title: legend_items})
        legends.update(extra_legend)

        # flatten the dictionary. make entries for the keys, which we'll format like subtitles.
        full_legend, nmax = {}, 15
        for title, legend in legends.items():
            full_legend[f"-- {title} --"] = self._empty_legend_patch
            if len(legend) < nmax:
                full_legend.update(legend)
            else:
                mylegend = {k: v for i, (k, v) in enumerate(legend.items()) if i < nmax}
                mylegend["<truncated>"] = self._empty_legend_patch
                full_legend.update(mylegend)

        legend = plt.gcf().legend(
            full_legend.values(),
            full_legend.keys(),
            loc="center right",
            # bbox_to_anchor=bbox,
        )

        for text in legend.get_texts():
            # make these look like subtitles
            if text.get_text().startswith("--") or text.get_text().startswith("\n--"):
                text.set_linespacing(3)
                text.set_weight("bold")

    @property
    def _empty_legend_patch(self):
        return mpl.patches.Rectangle((0, 0), 1, 1, fill=False, edgecolor="none", visible=False)

    def _format_axes(self, ycols_axs, *, xlabel):
        for i, (y, ax) in enumerate(ycols_axs.items()):
            if i == len(ycols_axs) - 1:
                ax.xaxis.set_major_formatter(mpl.dates.DateFormatter("%H:%M:%S"))
                ax.set_xlabel(xlabel)
            ax.set_ylabel(y)

            ax.tick_params(direction="inout")

            _, labels = ax.get_legend_handles_labels()
            title = "System" if any("Total" in l for l in labels) else "Processes"
            ax.set_title(title, x=0.05, y=0.85, pad=0)


@attrs.define(kw_only=True)
class _TimeTag:
    name: str = attrs.field()
    time: pd.Timestamp = attrs.field()
    color: str | tuple[float, float, float] = attrs.field()
    log_time: pd.Timestamp = attrs.field()
    time_delta: pd.Timedelta = attrs.field()
