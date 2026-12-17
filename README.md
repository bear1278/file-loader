# file-loader

A small command-line downloader written in Go. The idea is simple: instead of
pulling a big file over a single connection, it splits the file into chunks and
downloads several of them at the same time using HTTP range requests. If you
interrupt it, you lose nothing — the next run picks up right where it stopped.

## How it works

1. A `HEAD` request checks that the server reports a content length and
   supports range requests. If it doesn't, the URL is rejected.
2. The file is divided into chunks of a configurable size, and a fixed pool of
   workers downloads up to `max_concurrent_chunks` of them in parallel.
3. After each chunk lands on disk, its index is recorded in a `.progress`
   file (JSON) sitting next to the download. That's the whole resume
   mechanism: on restart, chunks already marked as done are skipped.
4. A progress bar shows how far along each file is, including the part that
   was recovered from a previous run.

## Features

- **Parallel chunked downloads.** Multiple range requests per file, with a
  worker pool sized by config.
- **Resume.** Kill the process or reboot mid-download and nothing is wasted —
  completed chunks are tracked in `<filename>.progress` and never fetched
  again. If the file on the server changed in the meantime (size mismatch),
  the stale state is detected and the download starts over.
- **Retries.** A failed chunk request is retried up to `max_retries` times
  with a configurable delay in between. One flaky chunk doesn't kill the whole
  download.
- **Graceful shutdown.** Ctrl+C cancels the context instead of killing the
  process outright. Workers stop taking new chunks, in-flight requests are
  aborted, and the progress file stays consistent, so resuming works.
- **Multiple URLs at once.** Pass as many as you want, they download
  concurrently.

## Requirements

Go 1.26 or newer. That's it — the dependencies (viper, mpb, errgroup) are
fetched automatically.

## Configuration

Settings live in `config.yaml` (looked up in the current directory first,
then in `./config`). The repo ships a sensible default:

```yaml
timeout: 30s               # per-request timeout
chunk_size_mb: 1           # size of a single chunk
max_concurrent_chunks: 8   # parallel range requests per file
retry_delay: 2s            # pause between retry attempts
max_retries: 3             # attempts per chunk before giving up
```

## Usage

```
go run . <directory> <url1> [url2 ...]
```

Download a single file:

```
go run . downloads https://example.com/big.iso
```

Several files into the same folder:

```
go run . ./out https://site.com/a.zip https://site.com/b.zip
```

Or build a binary first and use that:

```
go build -o file-loader .
./file-loader downloads https://example.com/big.iso
```

The saved file gets the last segment of the URL as its name, so
`https://example.com/docs/report.pdf` lands as `report.pdf` in the target
directory.

### Resuming an interrupted download

There is no special flag for it. Just run the same command again:

```
^C
go run . downloads https://example.com/big.iso
```

The progress bar starts at whatever percentage was already on disk. When the
download finishes you can delete the `.progress` file, though it's harmless to
leave around — it's rewritten automatically if the file or URL changes.

## Building

```
git clone https://github.com/bear1278/file-loader.git
cd file-loader
go build -o file-loader .
```

Cross-compile for another platform the usual way, e.g.:

```
GOOS=linux GOARCH=amd64 go build -o file-loader .
```

## Project layout

```
main.go                 entry point, wires up signals and the errgroup
config/                 config.yaml parsing and validation
internal/download/      chunk scheduling and writing to the target file
internal/fetch/         HTTP client: HEAD probing and range requests
internal/state/         .progress file handling (the resume logic)
internal/ui/            progress bar wrapper around mpb
```

## Known limitations

- Servers without `Accept-Ranges` support can't be used for chunked
  downloading, so they're refused.
- The output name comes straight from the URL, so URLs with query strings or
  no sensible filename at the end produce awkward names.
