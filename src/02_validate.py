# Databricks notebook source
from datetime import datetime, timezone
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "retail_pulse"


def T(name):
    return f"{CATALOG}.{SCHEMA}.{name}"


MAX_REJECTION_RATE_PCT = 20.0   # more rejected rows than this means something is wrong upstream
MAX_AGE_MINUTES = 24 * 60       # newest order must be less than one day old

results = []


def check(name, passed, detail):
    results.append((name, bool(passed), str(detail)))
    print(("PASS" if passed else "FAIL"), "-", name, "-", detail)



    from datetime import datetime, timezone
from pyspark.sql import functions as F

CATALOG, SCHEMA = "workspace", "retail_pulse"


def T(name):
    return f"{CATALOG}.{SCHEMA}.{name}"


MAX_REJECTION_RATE_PCT = 20.0   # more rejected rows than this means something is wrong upstream
MAX_AGE_MINUTES = 24 * 60       # newest order must be less than one day old

results = []


def check(name, passed, detail):
    results.append((name, bool(passed), str(detail)))
    print(("PASS" if passed else "FAIL"), "-", name, "-", detail)

