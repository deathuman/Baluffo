from src.jobs.adapters import static_scrapy


def test_child_timeout_window_scales_with_retries() -> None:
    assert (
        static_scrapy._child_timeout_window_s(
            source_name="Scrapy Studio",
            timeout_s=15,
            pages=["https://example.com/jobs"],
            retries=2,
        )
        == 90
    )
    assert (
        static_scrapy._child_timeout_window_s(
            source_name="Tequilaworks (Manual Website)",
            timeout_s=15,
            pages=["https://example.com/jobs"],
            retries=2,
        )
        == 60
    )
