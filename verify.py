import argparse
import sys

from storage import connect


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--run", required=True)
    parser.add_argument("--expected", type=int, required=True)
    args = parser.parse_args()
    if args.expected < 1:
        parser.error("--expected must be positive")
    with connect() as connection:
        row = connection.execute(
            "SELECT COUNT(*) AS count FROM edits WHERE payload->>'replay_run' = %s",
            (args.run,),
        ).fetchone()
    count = row["count"]
    print(f"Replay {args.run}: expected={args.expected}, unique database events={count}")
    return 0 if count == args.expected else 1


if __name__ == "__main__":
    sys.exit(main())
