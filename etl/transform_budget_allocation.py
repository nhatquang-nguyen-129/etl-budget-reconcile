import sys
from pathlib import Path
ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]
sys.path.append(str(ROOT_FOLDER_LOCATION))

import re

import pandas as pd

def transform_budget_allocation(
    df: pd.DataFrame,
    worksheet_name: str,
) -> pd.DataFrame:
    """
    Transform Budget Allocation
    ---
    Principles:
        1. Validate input
        2. Enrich budget columns
        3. Normalize date columns
        4. Calculate time range columns
        5. Enforce schema
    ---
    Returns:
        1. pandas.DataFrame:
            Transformed Budget Allocation DataFrame
    """

    # Validate input
    print(
        "🔄 [TRANSFORM] Validating column(s) for "
        f"{len(df)} row(s) of Budget Allocation..."
    )

    if df.empty:

        raise ValueError(
            "❌ [TRANSFORM] Failed to validate column(s) for Budget Allocation due to empty input DataFrame."
        )

    required_cols = {
        "budget_group",
        "category_level_1",
        "region",
        "details",
        "track",
        "pillar",
        "group",
        "month",
        "start_date",
        "end_date",
        "platform",
        "objective",
        "optimization",
        "initial_budget",
        "adjusted_budget",
        "additional_budget",
    }

    actual_cols = {
        str(col).strip()
        for col in df.columns
    }

    missing_cols = required_cols - actual_cols

    extra_cols = actual_cols - required_cols

    print(
        "✅ [TRANSFORM] Successfully validated DataFrame for Budget Allocation with "
        f"{df.shape} shape with total column(s) "
        f"{len(actual_cols)}/{len(required_cols)} total column including "
        f"{len(missing_cols)} missing column(s) and "
        f"{len(extra_cols)} extra column(s)."
    )

    if missing_cols:

        raise ValueError(
            f"❌ [TRANSFORM] Failed to transform validated DataFrame for Budget Allocation due to missing required column(s) "
            f"{sorted(missing_cols)}"
        )

    df = df.copy()

    # Normalize numeric columns
    for col in [
        "initial_budget",
        "adjusted_budget",
        "additional_budget",
    ]:

        print(
            "🔄 [TRANSFORM] Normalizing numeric column "
            f"{col} from validated DataFrame of Budget Allocation..."
        )

        series = df[col]

        cleaned = (
            series.astype("string")
            .str.strip()
        )

        is_null = cleaned.isna() | (cleaned == "")

        has_comma = cleaned.str.contains(",", regex=False)

        has_dot = cleaned.str.contains(".", regex=False)

        is_double_format = (
            ~is_null &
            has_comma &
            has_dot
        )

        if is_double_format.any():

            samples = cleaned[is_double_format].head(5).tolist()

            raise ValueError(
                "❌ [TRANSFORM] Failed to transform numeric column "
                f"{col} with sample "
                f"{samples} due to this column contains double format values mixed thousand/decimal separators which may be valid float but INVALID for integer-only budget."
            )

        is_plain_format = cleaned.str.fullmatch(r"-?\d+")

        is_comma_format = cleaned.str.fullmatch(r"-?\d{1,3}(,\d{3})+")

        is_dot_format = cleaned.str.fullmatch(r"-?\d{1,3}(\.\d{3})+")

        is_numeric = (
            is_plain_format |
            is_comma_format |
            is_dot_format
        ).fillna(False)

        is_invalid_format = (
            ~is_null &
            ~is_numeric
        )

        if is_invalid_format.any():

            samples = cleaned[is_invalid_format].head(5).tolist()

            raise ValueError(
                "❌ [TRANSFORM] Failed to transform numeric column "
                f"{col} with sample "
                f"{samples} due to this column contains invalid numeric format."
            )

        normalized = (
            cleaned
            .str.replace(",", "", regex=False)
            .str.replace(".", "", regex=False)
        )

        numeric = pd.to_numeric(normalized, errors="raise")

        df[col] = numeric.fillna(0).astype("Int64")

    # Transform derived columns
    df["actual_budget"] = (
        df["initial_budget"]
        + df["adjusted_budget"]
        + df["additional_budget"]
    ).astype("Int64")

    df["grouped_marketing_budget"] = (
        (df["budget_group"] == "KIDS").astype("Int64")
    ) * df["actual_budget"]

    df["grouped_supplier_budget"] = (
        (df["budget_group"] == "SUP").astype("Int64")
    ) * df["actual_budget"]

    df["grouped_store_budget"] = (
        (df["budget_group"] == "STORE").astype("Int64")
    ) * df["actual_budget"]

    df["grouped_ecommerce_budget"] = (
        (df["budget_group"] == "ECOM").astype("Int64")
    ) * df["actual_budget"]

    df["grouped_recruitment_budget"] = (
        (df["budget_group"] == "HR").astype("Int64")
    ) * df["actual_budget"]

    df["grouped_customer_budget"] = (
        (df["budget_group"] == "CS").astype("Int64")
    ) * df["actual_budget"]

    df["grouped_festival_budget"] = (
        (df["budget_group"] == "FES").astype("Int64")
    ) * df["actual_budget"]

    # Transform time columns
    today = pd.Timestamp.now(tz="Asia/Ho_Chi_Minh").date()

    worksheet_match = re.fullmatch(
        r"m(0[1-9]|1[0-2])(\d{4})",
        str(worksheet_name),
    )

    if worksheet_match is None:

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform month column with worksheet_name "
            f"{worksheet_name} due to worksheet_name is not in mMMYYYY format."
        )

    expected_month = f"{worksheet_match.group(2)}-{worksheet_match.group(1)}"

    df["month"] = df["month"].astype(str).str.strip()

    is_invalid_month = ~df["month"].str.fullmatch(r"\d{4}-(0[1-9]|1[0-2])")

    if is_invalid_month.any():

        samples = df.loc[is_invalid_month, "month"].head(5).tolist()

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform month column with "
            f"{int(is_invalid_month.sum())} invalid row(s) and sample "
            f"{samples} due to empty value or format other than YYYY-MM."
        )

    is_other_month = df["month"] != expected_month

    if is_other_month.any():

        samples = df.loc[is_other_month, "month"].head(5).tolist()

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform month column with "
            f"{int(is_other_month.sum())} row(s) and sample "
            f"{samples} due to month does not match worksheet_name "
            f"{worksheet_name} which expects "
            f"{expected_month}."
        )

    df["year"] = (
        df["month"]
        .str[:4]
        .astype(int)
        .astype("Int64")
    )

    for col in [
        "start_date",
        "end_date",
    ]:

        cleaned = (
            df[col].astype("string")
            .str.strip()
        )

        parsed = pd.to_datetime(
            cleaned,
            format="%Y-%m-%d",
            errors="coerce",
        )

        is_invalid_date = parsed.isna()

        if is_invalid_date.any():

            samples = cleaned[is_invalid_date].head(5).tolist()

            raise ValueError(
                "❌ [TRANSFORM] Failed to transform date column "
                f"{col} with "
                f"{int(is_invalid_date.sum())} invalid row(s) and sample "
                f"{samples} due to empty value or format other than YYYY-MM-DD."
            )

        df[col] = parsed.dt.date

    is_reversed_date = df["end_date"] < df["start_date"]

    if is_reversed_date.any():

        samples = (
            df.loc[is_reversed_date, ["start_date", "end_date"]]
            .astype(str)
            .head(5)
            .values
            .tolist()
        )

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform date columns with "
            f"{int(is_reversed_date.sum())} row(s) and sample "
            f"{samples} due to end_date is earlier than start_date."
        )

    month_start = pd.Timestamp(f"{expected_month}-01")

    month_end = month_start + pd.offsets.MonthEnd(0)

    is_outside_month = (
        (df["start_date"] < month_start.date()) |
        (df["end_date"] > month_end.date())
    )

    if is_outside_month.any():

        samples = (
            df.loc[is_outside_month, ["start_date", "end_date"]]
            .astype(str)
            .head(5)
            .values
            .tolist()
        )

        raise ValueError(
            "❌ [TRANSFORM] Failed to transform date columns with "
            f"{int(is_outside_month.sum())} row(s) and sample "
            f"{samples} due to dates are outside month "
            f"{expected_month}."
        )

    df["total_effective_time"] = (
        (df["end_date"] - df["start_date"])
        .apply(lambda x: x.days if pd.notnull(x) else 0)
        .astype("Int64")
    )

    df["total_passed_time"] = (
        (today - df["start_date"])
        .apply(lambda x: x.days if pd.notnull(x) else 0)
        .astype("Int64")
    )

    print(
        "✅ [TRANSFORM] Successfully transformed "
        f"{len(df)} row(s) of Budget Allocation."
    )

    return df