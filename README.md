# GSMaP v8 FTP downloader

`download_gsmap.py` downloads hourly GSMaP_MVK v8 NetCDF files for an
inclusive date range. It works with Python 3.9 or newer and uses only the
Python standard library.

The remote archive is arranged by year, month, and day. Local files are
written directly into year directories:

```text
OUTPUT/
├── 2020/
│   ├── gsmap_mvk.20200101.0000.v8.0000.1.nc
│   ├── gsmap_mvk.20200101.0100.v8.0000.1.nc
│   └── ...
└── 2021/
    └── ...
```

The downloader discovers the actual v8 suffix used on each remote day instead
of assuming that it will always be `v8.0000.1`. It requires exactly one
matching file for each requested hour.

## Credentials

The password is never accepted as a command-line option. The script checks
these sources in order:

1. The `GSMAP_FTP_PASSWORD` environment variable.
2. A `~/.netrc` entry for `hokusai.eorc.jaxa.jp`.
3. A hidden prompt when running interactively.

To use an environment variable without putting the password in shell history:

```bash
read -s GSMAP_FTP_PASSWORD
export GSMAP_FTP_PASSWORD
# Run one of the download commands below.
unset GSMAP_FTP_PASSWORD
```

Alternatively, add this entry to `~/.netrc`, substituting the password issued
by JAXA:

```text
machine hokusai.eorc.jaxa.jp
    login rainmap
    password YOUR_JAXA_PASSWORD
```

Protect that file:

```bash
chmod 600 ~/.netrc
```

Do not put the password in this repository, a batch script, or a shared
configuration file.

## Usage

Download one day:

```bash
python3 download_gsmap.py \
  --start-date 2020-01-01 \
  --end-date 2020-01-01 \
  --output-dir "$PWD/gsmap_data"
```

Download a full year:

```bash
python3 download_gsmap.py \
  --start-date 2020-01-01 \
  --end-date 2020-12-31 \
  --output-dir /path/to/gsmap
```

Preview the remote selection and local paths without creating directories:

```bash
python3 download_gsmap.py \
  --start-date 2020-01-01 \
  --end-date 2020-01-02 \
  --output-dir /path/to/gsmap \
  --dry-run
```

The default is one FTP connection. If JAXA permits parallel connections, use
`--workers 2` or `--workers 4`. The script caps this setting at eight.

Run `python3 download_gsmap.py --help` for all options.

## FTP security

The provider's documented access method is plain FTP. Plain FTP does **not**
encrypt the username, password, filenames, or transferred data. The script
prints a warning whenever it uses plain FTP.

Use `--tls` to require explicit FTPS:

```bash
python3 download_gsmap.py ... --tls
```

There is no automatic fallback from FTPS to plain FTP. If the server does not
support explicit FTPS, `--tls` fails without exposing the password over a
plain FTP login.

## Restart and validation behavior

Downloads are written to `FILENAME.nc.part` in the destination year directory.
The `.part` file is atomically renamed only after FTP reports a completed
transfer and its size matches the server's `SIZE` response.

On a rerun, the script:

- skips a final file whose size matches the remote file;
- resumes a `.part` file with FTP `REST` when supported;
- restarts the file from byte zero if `REST` is unsupported; and
- leaves an existing mismatched final file untouched until its replacement is
  complete.

If the server does not provide `SIZE`, a successful FTP completion response is
used and existing files are conservatively downloaded again. FTP does not
provide a checksum through this archive interface.

Missing or ambiguous hourly files are reported while the rest of the range
continues. The process exits with status `1` if any requested hour is missing
or failed, which makes gaps visible to shell and batch automation.

Do not run two copies targeting the same output directory and date range at
the same time.

## Running at NERSC

A non-leap year contains 8,760 hourly files. JAXA documents an approximate size
of 5 MB per file, so allow roughly 44 GB per year plus quota headroom.

For a long download, use one of the NERSC Data Transfer Nodes rather than a
shared Perlmutter login node. NERSC explicitly lists Python scripts that
download from remote sources as an intended DTN workload:

<https://docs.nersc.gov/systems/dtn/>

For example:

```bash
ssh YOUR_NERSC_USERNAME@dtn01.nersc.gov
cd /path/to/gsmap_downloader
python3 download_gsmap.py \
  --start-date 2020-01-01 \
  --end-date 2020-12-31 \
  --output-dir "$SCRATCH/gsmap"
```

The DTNs mount Perlmutter scratch at `/global/pscratch`, and `$SCRATCH` points
to the user's scratch directory. A Community File System path can be supplied
to `--output-dir` instead when the data belong in project storage. Do not use
the small DTN `/tmp` filesystem for the dataset.

## Tests

The test suite uses mocked FTP sessions and temporary directories. It never
contacts JAXA and does not need credentials:

```bash
cd gsmap_downloader
python3 -m unittest -v
```

The GSMaP v8 directory layout, filename rules, and approximate file size come
from JAXA's format document:

<https://sharaku.eorc.jaxa.jp/GSMaP/document/new/DataFormatDescription_MVK_RNL_v8.0000.pdf>
