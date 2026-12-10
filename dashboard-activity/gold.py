GOLD_TABLES = (
    "daily_app_usage",
    "window_usage",
    "daily_afk_summary",
)


def load_gold_tables(catalog):
    return {
        table_name: catalog.load_table(f"analytics.{table_name}")
        .scan()
        .to_arrow()
        .to_pandas()
        for table_name in GOLD_TABLES
    }
