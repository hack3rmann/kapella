# Kapella

Kapella runs a Bash command on each file in a dataset and collects the outputs. The coordinator (`kapellmeister`) keeps the queue in SQLite. Workers (`musikant`) each fetch one input at a time, run the command, and send the declared output files back to the coordinator.

## Quick start

On a Linux machine with Rust and Bash, open three terminals in the repository root. In the first, build the binaries and start the coordinator.

```bash
cargo build --release --locked -p kapellmeister -p musikant -p kapella
./target/release/kapellmeister
```

In the second, connect a worker.

```bash
./target/release/musikant --master 127.0.0.1:4700
```

For a LAN run, run `musikant` on each compute node with the coordinator's IP address. Use a trusted network. The current TCP connection is unencrypted and unauthenticated.

In the third terminal, use the same Unix account as the coordinator to submit the [text example](docs/examples/mvp-text-based). Pass the directory containing `Kapella.toml` to `kapella start`.

```bash
job_dir=$(mktemp -d)
cp -r docs/examples/mvp-text-based/{Kapella.toml,setup.bash,data} "$job_dir/"
./target/release/kapella start "$job_dir"
./target/release/kapella status
```

Run `status` again to check progress. On a fresh database, a successful run ends with `done` at 10 and `failed` at 0. Results are stored under the job directory on the coordinator. Compare the first output with its input:

```bash
cmp "$job_dir/data/a.txt" "$job_dir/results/data/a.txt/output.txt"
```

A successful comparison prints nothing. Use Ctrl+C in the worker and coordinator terminals to stop them.

## Defining a job

Create a directory on the coordinator with a `Kapella.toml` manifest, a setup script, and your inputs. This manifest counts the words in each text file:

```toml
id = "word-count"

[env]
id = "text-tools"
setup = "setup.bash"

[job]
dataset = ["data/*.txt"]
command = 'wc -w < "$KAPELLA_ITEM" > count.txt'
outputs = ["count.txt"]
```

For this example, `setup.bash` can contain just `:` (a Bash no-op). If your command needs extra tools, install them in that script. It runs in the worker's environment directory, which the job command can access through `$KAPELLA_ENV`. Each worker reuses the environment across items and rebuilds it when the setup script changes.

Place a file such as `data/sample.txt` in the job directory and submit the directory with `kapella start /absolute/path/to/job`. Each matching file gets its own working directory on the worker. `$KAPELLA_ITEM` points to the local input, and `outputs` lists the files to return. For `data/sample.txt`, the coordinator saves the count to `results/data/sample.txt/count.txt` inside the job directory.

[Установка с mTLS и выделенными пользователями](deploy/README.md)

Dataset patterns can also be absolute paths on the coordinator, both in `Kapella.toml` and with `kapella add`. For an input outside the job directory, results go under `results/absolute/`, followed by the full input path without its leading slash. The system service allows external inputs under `KAPELLA_DATASET_ROOT`.

[Пример задания inverse_CAD для STL и OBJ](docs/examples/inverse-cad/README.md)
