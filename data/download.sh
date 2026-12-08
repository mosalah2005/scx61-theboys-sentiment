#!/usr/bin/env bash
# Downloads the REAL dataset (Amazon Fine Food Reviews, ~568k reviews, ~300 MB).
# Needs a free Kaggle account: put your API token in ~/.kaggle/kaggle.json
# (never commit it).  Without it, use the random generator instead:
#   python data/make_sample.py --n 200000 --out data/reviews_big.csv
set -e
cd "$(dirname "$0")"
pip install -q kaggle
kaggle datasets download -d snap/amazon-fine-food-reviews -p . --unzip
ls -lh Reviews.csv
