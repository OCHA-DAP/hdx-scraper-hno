from collections import defaultdict

import pytest
from hdx.location.adminlevel import AdminLevel
from hdx.utilities.dateparse import parse_date

from hdx.scraper.hno.hapi_output import HAPIOutput


class MockTimePeriodHelper:
    def get_startdate(self):
        return parse_date("2025-01-01")

    def get_enddate(self):
        return parse_date("2025-12-31")


class MockErrorHandler:
    def add_message(self, *args, **kwargs):
        pass

    def add_missing_value_message(self, *args, **kwargs):
        pass


@pytest.mark.parametrize(
    "iso3,name,pcode,expected",
    [
        # Source p-code MZ0112 is Metarica in the global p-codes
        ("MOZ", "Mueda", "MZ0112", ("MOZ.002", "MOZ.002.011")),
        # Not matched to Cidade da Matola
        ("MOZ", "Cidade De Maputo", "MZ0601", ("", "")),
        # Source p-code ML0402 is for both Bla and Segou
        # The areas of these have clearly changed. Much of Bla is now in another region
        ("MLI", "BLA", "ML0402", ("", "")),
        ("MLI", "SEGOU", "ML0402", ("MLI.004", "")),
        ("MLI", "NIAFUNKE", "ML0604", ("MLI.006", "")),
    ],
)
def test_matching_exceptions(configuration, iso3, name, pcode, expected):
    hapi_output = HAPIOutput(
        configuration, MockTimePeriodHelper(), MockErrorHandler(), "test"
    )
    headers = (
        "Location",
        "Admin Level",
        "P-Code",
        "Legacy P-Code",
        "Name",
        "Parent P-Code",
    )
    rows = [
        dict(zip(headers, row))
        for row in (
            ("MOZ", 1, "MOZ.001", "MZ01", "Niassa", "MOZ"),
            ("MOZ", 1, "MOZ.002", "MZ02", "Cabo Delgado", "MOZ"),
            ("MOZ", 1, "MOZ.010", "MZ10", "Maputo", "MOZ"),
            ("MOZ", 2, "MOZ.001.012", "MZ0112", "Metarica", "MOZ.001"),
            ("MOZ", 2, "MOZ.002.011", "MZ0211", "Mueda", "MOZ.002"),
            ("MOZ", 2, "MOZ.010.001", "MZ1001", "Cidade da Matola", "MOZ.010"),
            ("MLI", 1, "MLI.004", "ML04", "Segou", "MLI"),
            ("MLI", 1, "MLI.006", "ML06", "Timbuktu", "MLI"),
            ("MLI", 2, "MLI.004.001", "ML0401", "Segou", "MLI.004"),
            ("MLI", 2, "MLI.004.002", "ML0402", "Bla", "MLI.004"),
            ("MLI", 2, "MLI.006.004", "ML0604", "Soumpi", "MLI.006"),
        )
    ]
    hapi_output._admins = []
    for admin_level in (1, 2):
        admin = AdminLevel(
            hapi_output.get_admin_config(admin_level), admin_level=admin_level
        )
        admin.setup_from_iterable(rows)
        hapi_output._admins.append(admin)

    row = defaultdict(str)
    row.update(
        {
            "Admin 1 Name": "",
            "Admin 1 PCode": "",
            "Admin 2 Name": name,
            "Admin 2 PCode": pcode,
            "Cluster": "ALL",
            "Population": 1,
            "In Need": 1,
        }
    )
    hapi_output.process(iso3, {(pcode, "ALL", "", ""): row})
    results = {
        (row["admin1_code"], row["admin2_code"])
        for row in hapi_output.get_global_rows().values()
    }
    assert results == {expected}


def test_no_admin2_pcode_admin2s(configuration):
    rows = [
        # Country, level, p-code, legacy p-code, name, parent
        ("SOM", 1, "SOM.012", "SO22", "Banadir", "SOM"),
        ("SOM", 2, "SOM.012.008", "SO2208", "Heliwa", "SOM.012"),
        ("SOM", 2, "SOM.012.009", "SO2209", "Hodan", "SOM.012"),
        ("SOM", 2, "SOM.012.010", "SO2210", "Kaxda", "SOM.012"),
    ]
    headers = (
        "Location",
        "Admin Level",
        "P-Code",
        "Legacy P-Code",
        "Name",
        "Parent P-Code",
    )
    rows = [dict(zip(headers, row)) for row in rows]
    hapi_output = HAPIOutput(
        configuration, MockTimePeriodHelper(), MockErrorHandler(), "test"
    )
    hapi_output._admins = []
    for admin_level in (1, 2):
        admin = AdminLevel(admin_level=admin_level)
        admin.setup_from_iterable(rows)
        hapi_output._admins.append(admin)
    for name, code, expected in (
        ("Hodan", "SO2208", ""),
        ("Kaxda", "SO2210", "SOM.012.010"),
    ):
        row = defaultdict(str)
        row.update(
            {
                "Admin 2 Name": name,
                "Admin 2 PCode": code,
                "Cluster": "ALL",
                "Population": 1,
            }
        )
        hapi_output.process("SOM", {(code, "ALL", "", ""): row})
        result = list(hapi_output.get_global_rows().values())[-1]
        assert result["provider_admin2_name"] == name
        assert result["admin1_code"] == "SOM.012"
        assert result["admin2_code"] == expected
        assert result["admin_level"] == 2
