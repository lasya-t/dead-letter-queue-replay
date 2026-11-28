"""python -m dlq   (needs Redis: REDIS_URL)"""
import pandas as pd

from dlq.experiments import fix_and_replay, policies

pd.set_option("display.width", 250)
pd.set_option("display.max_colwidth", 90)


def main() -> None:
    print("== 3,000 orders, provisioning API down for ticks 40-55, 20 messages per tick\n"
          + policies().to_string(index=False))
    print("\n== fix and replay\n" + fix_and_replay().to_string(index=False))


if __name__ == "__main__":
    main()
