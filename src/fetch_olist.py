import argparse
import shutil
import sys
from pathlib import Path, PurePosixPath
from tempfile import TemporaryDirectory
from urllib.error import URLError
from urllib.request import Request, urlopen
from zipfile import BadZipFile, ZipFile

from contracts import OPTIONAL_BRONZE, TABLES

URL = "https://www.kaggle.com/api/v1/datasets/download/olistbr/brazilian-ecommerce"
DATA_CARD = "https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce"


def download(destination):
    required = {table.filename for table in TABLES.values()}
    allowed = required | set(OPTIONAL_BRONZE.values())
    destination.mkdir(parents=True, exist_ok=True)
    if all((destination / name).is_file() for name in allowed):
        print(f"Olist input already present in {destination}")
        return

    with TemporaryDirectory(prefix=".olist-", dir=destination) as temporary:
        work = Path(temporary)
        archive = work / "olist.zip"
        with urlopen(Request(URL, headers={"User-Agent": "olist-lakehouse/1"}), timeout=60) as response:
            with archive.open("wb") as output:
                shutil.copyfileobj(response, output)

        with ZipFile(archive) as source:
            members = {}
            for member in source.infolist():
                name = PurePosixPath(member.filename).name
                if not member.is_dir() and name in allowed:
                    if name in members:
                        raise ValueError(f"Archive contains duplicate CSV: {name}")
                    members[name] = member
            if not required <= members.keys():
                missing = ", ".join(sorted(required - members.keys()))
                raise ValueError(f"Olist archive is missing: {missing}")
            # Extract only the expected CSV basenames into a private staging directory.
            for name, member in members.items():
                target = destination / name
                if target.exists():
                    continue
                candidate = work / name
                with source.open(member) as csv_file, candidate.open("wb") as output:
                    shutil.copyfileobj(csv_file, output)
                candidate.replace(target)
    print(f"Olist CSVs available in {destination}")


def main():
    parser = argparse.ArgumentParser(description="Fetch the public Olist CSV archive.")
    parser.add_argument("--destination", type=Path, default=Path("data/raw"))
    args = parser.parse_args()
    try:
        download(args.destination)
    except (OSError, URLError, BadZipFile, ValueError) as error:
        print(f"Could not fetch Olist: {error}", file=sys.stderr)
        print(f"Download from {DATA_CARD} and extract the CSVs to {args.destination}.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
