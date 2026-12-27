from src.jobs.adapters.parsers.location import normalize_location_details


def test_normalize_location_details_parses_full_japanese_addresses() -> None:
    for value in (
        "東京都千代田区神田錦町2丁目2番地1　KANDA SQUARE",
        "東京都渋谷区南平台町16番17号　住友不動産渋谷ガーデンタワー 他(1)",
        "東京都港区港南1-2-70 品川シーズンテラス",
    ):
        details = normalize_location_details(value)
        assert details["city"] == "Tokyo"
        assert details["country"] == "JP"
        assert details["locationSummary"] == "Tokyo, JP"


def test_normalize_location_details_rejects_japanese_prose() -> None:
    for value in (
        "東京都渋谷区でゲーム開発をしている会社です",
        "東京都港区で一緒に働きましょう",
    ):
        details = normalize_location_details(value)
        assert details["city"] == ""
        assert details["country"] == ""
        assert details["locationSummary"] == ""
