import datetime as dt
import json

import pytest

from crosscheck.consumer import Invalid, validate

LO, HI = dt.date(2016, 2, 13), dt.date(2016, 5, 22)
GOOD = {"item_id": "FOODS_1_001", "store_id": "CA_1", "sales_date": "2016-02-14", "units_sold": 6}


def test_good_and_zero_sales_kept():
    assert validate(json.dumps(GOOD).encode(), LO, HI)["sales_date"] == dt.date(2016, 2, 14)
    assert validate(json.dumps({**GOOD, "units_sold": 0}).encode(), LO, HI)["units_sold"] == 0


@pytest.mark.parametrize("raw,reason", [
    (b"{broken", "bad_json"),
    (b"[1,2]", "not_an_object"),
    (json.dumps({k: v for k, v in GOOD.items() if k != "store_id"}).encode(), "missing_store_id"),
    (json.dumps({**GOOD, "item_id": None}).encode(), "null_item_id"),
    (json.dumps({**GOOD, "units_sold": "six"}).encode(), "units_not_integer"),
    (json.dumps({**GOOD, "units_sold": 2.5}).encode(), "units_not_integer"),
    (json.dumps({**GOOD, "units_sold": True}).encode(), "units_not_integer"),
    (json.dumps({**GOOD, "sales_date": "2016-02-30"}).encode(), "bad_date"),
    (json.dumps({**GOOD, "units_sold": -5}).encode(), "negative_units"),
    (json.dumps({**GOOD, "sales_date": "2015-01-01"}).encode(), "outside_window"),
])
def test_rejections(raw, reason):
    with pytest.raises(Invalid, match=reason):
        validate(raw, LO, HI)
