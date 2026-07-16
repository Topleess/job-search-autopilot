from job_funnel.models import SourceRunResult, SourceStatus


def test_source_run_result_is_typed_and_validates_counts() -> None:
    result = SourceRunResult(
        source="example",
        status=SourceStatus.SUCCESS,
        fetched=2,
        accepted=1,
    )

    assert result.status is SourceStatus.SUCCESS
    assert result.fetched == 2


def test_source_run_result_rejects_negative_counts() -> None:
    try:
        SourceRunResult(source="example", status=SourceStatus.FAILED, fetched=-1)
    except ValueError as exc:
        assert "non-negative" in str(exc)
    else:
        raise AssertionError("negative counts must be rejected")
