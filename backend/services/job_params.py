# checks the job settings before we start spark
# the names follow the ml_job contract agreed with B

import math

WORKERS = (1, 2, 4, 8)


def _number(params, key, check, message):
    """Converts params[key] to float if it was sent, returns an error or None."""
    if params.get(key) in (None, ""):
        return None
    # float(True) is 1.0, so booleans have to be refused first
    if isinstance(params[key], bool):
        return message
    try:
        value = float(params[key])
    except (TypeError, ValueError, OverflowError):
        return message
    if not math.isfinite(value) or not check(value):
        return message
    params[key] = value
    return None


def _whole(params, key, check, message):
    error = _number(params, key, lambda v: v == int(v) and check(v), message)
    if not error and params.get(key) not in (None, ""):
        params[key] = int(params[key])
    return error


def check_params(job_type: str, params: dict):
    """Returns an error message, or None when the settings are fine."""
    for key, value in params.items():
        # NaN and Infinity can't be sent back in the response
        if isinstance(value, float) and not math.isfinite(value):
            return f"{key} must be a finite number"

    error = _whole(params, "num_workers", lambda v: v in WORKERS, "num_workers must be 1, 2, 4 or 8")
    if error or job_type != "ml":
        return error

    algorithm = params.get("algorithm")
    if algorithm not in ("linear_regression", "logistic_regression", "kmeans", "fpgrowth"):
        return "Unknown algorithm"

    features = params.get("feature_cols")
    if features is not None and (not isinstance(features, list) or not features):
        return "Choose at least one feature column"

    if algorithm in ("linear_regression", "logistic_regression"):
        if features and params.get("target_col") in features:
            return "The target column can't be a feature too"
        return _number(params, "test_size", lambda v: 0 < v < 1, "test_size must be between 0 and 1")

    if algorithm == "kmeans":
        return _whole(params, "k", lambda v: v >= 2, "k must be a whole number, 2 or more")

    pair = (params.get("transaction_col"), params.get("item_col"))
    if not params.get("items_col"):
        if not all(pair):
            return "FP-Growth needs items_col, or transaction_col and item_col"
        if pair[0] == pair[1]:
            return "The transaction and item columns must be different"
    for key in ("min_support", "min_confidence"):
        error = _number(params, key, lambda v: 0 < v <= 1, f"{key} must be more than 0 and at most 1")
        if error:
            return error
    return None
