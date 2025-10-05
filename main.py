import argparse
from datetime import datetime
import logging
import os
import string
import sys
import time

from kafka import KafkaConsumer, KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError

# Payload pool configuration.
# # Tis is a performance optimization to efficiently generate random-like data for message payloads
_PAYLOAD_POOL_BYTES = 1048576  # 1 MiB
_PAYLOAD_POOL = bytearray()
_POOL_SIZE = 0
_POOL_IDX = 0


def _init_payload_pool() -> None:
    """(Re)initialize the random alnum payload pool.

    This function initializes or reinitializes a global pool of random
    alphanumeric bytes used for fast payload generation. If the configured
    pool size is zero or less, it disables the pool.
    """
    global _PAYLOAD_POOL, _POOL_SIZE, _POOL_IDX
    if _PAYLOAD_POOL_BYTES <= 0:
        _PAYLOAD_POOL = bytearray()
        _POOL_SIZE = 0
        _POOL_IDX = 0
        return
    _PAYLOAD_POOL = bytearray(_rand_alnum_bytes(_PAYLOAD_POOL_BYTES))
    _POOL_SIZE = len(_PAYLOAD_POOL)
    _POOL_IDX = 0


def _payload_from_pool(n: int) -> bytes:
    """Return n random-looking alnum bytes fast by slicing from a prebuilt pool.

    Falls back to direct generation if the requested size exceeds the pool size.

    Args:
        n (int): Number of bytes to return.

    Returns:
        bytes: A bytes object containing n random alphanumeric characters.
    """
    global _POOL_IDX
    if n <= 0:
        return b""
    if _POOL_SIZE == 0:
        _init_payload_pool()
    if _POOL_SIZE == 0 or n >= _POOL_SIZE:
        # Very large request or pool disabled → generate directly
        return _rand_alnum_bytes(n)
    # Fast slice with wrap-around
    if _POOL_IDX + n <= _POOL_SIZE:
        out = bytes(_PAYLOAD_POOL[_POOL_IDX : _POOL_IDX + n])
        _POOL_IDX += n
        if _POOL_IDX == _POOL_SIZE:
            _POOL_IDX = 0  # wrap
        return out
    # Wrap across end of pool
    first = _POOL_SIZE - _POOL_IDX
    out = bytes(_PAYLOAD_POOL[_POOL_IDX:]) + bytes(_PAYLOAD_POOL[: n - first])
    _POOL_IDX = n - first  # new index after wrap
    return out


class MicrosecondFormatter(logging.Formatter):
    """Custom logging formatter that includes microseconds in the timestamp.

    This formatter overrides the default time formatting to include
    microsecond precision in log messages.
    """

    def formatTime(self, record, datefmt=None):
        dt = datetime.fromtimestamp(record.created)
        if datefmt:
            return dt.strftime(datefmt)
        return dt.strftime("%Y-%m-%d %H:%M:%S.%f")


logger = logging.getLogger("blinktest")

# Precomputed alphanumeric table for fast payload generation
ALNUM_TABLE = (string.ascii_letters + string.digits).encode()


def _rand_alnum_bytes(n: int) -> bytes:
    """Return n random alphanumeric bytes (A-Z, a-z, 0-9) efficiently.

    Uses os.urandom to generate random bytes and maps each byte modulo 62
    to select a character from the alphanumeric table.

    Args:
        n (int): Number of random alphanumeric bytes to generate.

    Returns:
        bytes: A bytes object containing n random alphanumeric characters.
    """
    # Note: generator expression over bytes is implemented in C and is fast
    rnd = os.urandom(n)
    return bytes(ALNUM_TABLE[b % 62] for b in rnd)


def _setup_logging(debug: bool):
    """Set up root logging handler with microsecond precision timestamps.

    Args:
        debug (bool): If True, set logging level to DEBUG; otherwise INFO.
    """
    handler = logging.StreamHandler()
    handler.setFormatter(
        MicrosecondFormatter(
            fmt="%(asctime)s %(levelname)s %(message)s", datefmt="%Y-%m-%d %H:%M:%S.%f"
        )
    )
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    if debug:
        root.setLevel(logging.DEBUG)
    else:
        root.setLevel(logging.INFO)


def _setup_parser() -> argparse.ArgumentParser:
    """Create and configure the command-line argument parser.

    Returns:
        argparse.ArgumentParser: Configured argument parser with subcommands.
    """
    parser = argparse.ArgumentParser(
        description="Run a Kafka producer or consumer that continuously sends or receives messages.",  # noqa: E501
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    parser.add_argument(
        "-d",
        "--debug",
        action="store_true",
        help="Enable debug logging",
    )
    subparsers = parser.add_subparsers(
        dest="mode",
        required=True,
        title="subcommands",
        description="Available subcommands",
    )

    parser.add_argument(
        "-b",
        "--bootstrap",
        default="localhost:9092",
        help="Bootstrap server host:port",
    )

    common = argparse.ArgumentParser(add_help=False)
    common.add_argument(
        "-f",
        "--frequency",
        type=int,
        default=1,
        help="Messages per second rate limit. If 0, run as fast as possible.",
    )
    common.add_argument(
        "-n",
        "--num",
        type=int,
        default=0,
        help="Number of messages to send/receive before stopping. If 0, run unlimited.",
    )
    common.add_argument(
        "-t",
        "--topic",
        default="hits",
        help="Topic name to use.",
    )

    p_parser = subparsers.add_parser(
        "p",
        help="Run a producer that continuously sends messages.",
        parents=[common],
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p_parser.add_argument(
        "-s",
        "--size",
        type=int,
        default=0,
        help="Optional payload bytes to append to each message.",
    )

    c_parser = subparsers.add_parser(
        "c",
        help="Run a consumer that continuously receives messages.",
        parents=[common],
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    c_parser.add_argument(
        "-g",
        "--group",
        default="blinktest",
        help="Consumer group id to use (enables offset commits and stable resume).",
    )

    subparsers.add_parser("l", help="List available topics.")

    return parser


def ensure_topic(
    topic: str,
    bootstrap_servers: str,
    num_partitions: int = 1,
    replication_factor: int = 1,
) -> None:
    """Create a Kafka topic if it does not already exist.

    Args:
        topic (str): Name of the topic to create.
        bootstrap_servers (str): Kafka bootstrap servers.
        num_partitions (int, optional): Number of partitions for the topic. Defaults to 1.
        replication_factor (int, optional): Replication factor for the topic. Defaults to 1.

    This function attempts to create the specified topic and logs the outcome.
    If the topic already exists, it logs that information and does nothing.
    """
    admin = KafkaAdminClient(bootstrap_servers=bootstrap_servers, client_id="blinktest-admin")
    try:
        existing = admin.list_topics()
        if topic in existing:
            return
        new_topics = [
            NewTopic(
                name=topic,
                num_partitions=num_partitions,
                replication_factor=replication_factor,
            )
        ]
        admin.create_topics(new_topics=new_topics, validate_only=False)
        logger.info(f"Created topic '{topic}' with {num_partitions} partitions")
    except TopicAlreadyExistsError:
        logger.info(f"Topic '{topic}' already exists")
    finally:
        admin.close()


def _throttle(frequency: int) -> None:
    """Sleep to throttle message processing rate according to frequency.

    Args:
        frequency (int): Messages per second rate limit. If 0, no sleep occurs.
    """
    if frequency > 0:
        time.sleep(1 / frequency)


def produce(topic: str, frequency: int, bootstrap: str, num: int, size: int) -> None:
    """Run a Kafka producer that continuously sends messages.

    Args:
        topic (str): Kafka topic to send messages to.
        frequency (int): Messages per second rate limit.
        bootstrap (str): Kafka bootstrap servers.
        num (int): Number of messages to send before stopping. 0 for unlimited.
        size (int): Extra payload size in bytes to append to each message.

    This function ensures the topic exists, then sends messages with optional
    appended payloads at the specified rate until the count is reached.
    """
    ensure_topic(topic, bootstrap)
    producer = KafkaProducer(
        bootstrap_servers=[bootstrap],
        acks="all",  # wait for full commit
        enable_idempotence=True,  # prevent duplicates on retries
        retries=5,  # retry on temporary failures
        linger_ms=10,  # small batching (optional)
        max_in_flight_requests_per_connection=1,  # ensure ordering even with retries
    )
    count = 0
    while True:
        msg = f"Hello Blink! {count}".encode()
        if size > 0:
            # Generate payload from prebuilt pool (reduces syscalls and Python overhead)
            msg += b" " + _payload_from_pool(size)
        fut = producer.send(topic, msg)
        md = fut.get(timeout=10)
        logger.info(f"Sent [{md.topic}:{md.partition}] offset={md.offset} value={msg}")
        producer.flush()
        count += 1
        if num > 0 and count >= num:
            break
        _throttle(frequency)


def consume(topic: str, frequency: int, bootstrap: str, num: int, group: str) -> None:
    """Run a Kafka consumer that continuously receives messages.

    Args:
        topic (str): Kafka topic to consume messages from.
        frequency (int): Messages per second rate limit.
        bootstrap (str): Kafka bootstrap servers.
        num (int): Number of messages to consume before stopping. 0 for unlimited.
        group (str): Consumer group id to use (required for stable resume across broker restarts).

    This function checks if the topic exists, then consumes messages from the
    earliest offset, logging each message until the count is reached.
    """
    # Check if topic exists
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="blinktest-admin")
    try:
        topics = admin.list_topics()
        if topic not in topics:
            logger.error(f"Topic '{topic}' does not exist on bootstrap {bootstrap}")
            sys.exit(1)
    finally:
        admin.close()

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[bootstrap],
        group_id=group,
        #enable_auto_commit=True,
        #auto_offset_reset="earliest",
    )
    count = 0
    for msg in consumer:
        logger.info(
            f"Consumed [{msg.topic}:{msg.partition}] offset={msg.offset} key={msg.key} value={msg.value}"  # noqa: E501
        )
        count += 1
        if num > 0 and count >= num:
            break
        _throttle(frequency)


def list_topics(bootstrap: str) -> None:
    """List and log available Kafka topics.

    Args:
        bootstrap (str): Kafka bootstrap servers.
    """
    admin = KafkaAdminClient(bootstrap_servers=bootstrap, client_id="blinktest-admin")
    try:
        topics = admin.list_topics()
        logger.info(f"Available topics: {topics}")
    finally:
        admin.close()


def main(args) -> None:
    """Main entry point to run producer, consumer, or list topics based on args.

    Args:
        args: Parsed command-line arguments with mode and relevant parameters.

    This function dispatches to the appropriate operation based on the mode
    argument and handles keyboard interruption gracefully.
    """
    try:
        if args.mode == "p":
            produce(args.topic, args.frequency, args.bootstrap, args.num, args.size)
        elif args.mode == "c":
            consume(args.topic, args.frequency, args.bootstrap, args.num, args.group)
        elif args.mode == "l":
            list_topics(args.bootstrap)
        else:
            logger.error(
                f"Unknown mode {args.mode}. This is a code problem whereas parser and invocation do not match."  # noqa: E501
            )
    except KeyboardInterrupt:
        logger.info("Interrupted")
        sys.exit(0)


if __name__ == "__main__":
    parser = _setup_parser()
    args = parser.parse_args()
    _setup_logging(debug=args.debug)
    _init_payload_pool()
    main(args)
