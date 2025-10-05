# Blink Test

A little test client to test Blink, a Kafka-compatible messaging server written in Rust, see `~/workspace/learn_rust/3rdparty/Blink`

## Usage

Explore the onlinehelp. Subcommands might have additional options

```sh
$ uv run main.py -h
usage: main.py [-h] [-d] [-b BOOTSTRAP] {p,c,l} ...

Run a Kafka producer or consumer that continuously sends or receives messages.

options:
  -h, --help            show this help message and exit
  -d, --debug           Enable debug logging (default: False)
  -b BOOTSTRAP, --bootstrap BOOTSTRAP
                        Bootstrap server host:port (default: localhost:9092)

subcommands:
  Available subcommands

  {p,c,l}
    p                   Run a producer that continuously sends messages.
    c                   Run a consumer that continuously receives messages.
    l                   List available topics.
```
