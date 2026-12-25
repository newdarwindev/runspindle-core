"""Include the offline Temporal suites in component unittest discovery."""

from tools.test_temporal_contract_receipts import TemporalReceiptValidationTests
from tools.test_temporal_local_no_rebuild import TemporalLocalNoRebuildTests

__all__ = ["TemporalLocalNoRebuildTests", "TemporalReceiptValidationTests"]
