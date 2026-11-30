from pathlib import Path
from typing import Any, Generator

import pytest

from phable import Grid, GridCol, Marker, Ref, XetoCLI


@pytest.fixture(params=["json", "zinc"], scope="module")
def io_format(request) -> Generator[str, None, None]:
    yield request.param


@pytest.fixture(
    params=[
        XetoCLI(
            io_format="json",
        ),
        XetoCLI(
            io_format="zinc",
        ),
    ],
    scope="module",
)
def xeto_cli(request) -> Generator[XetoCLI, None, None]:
    yield request.param


@pytest.fixture(autouse=True)
def xeto_workdir(monkeypatch: pytest.MonkeyPatch) -> None:
    # The xeto CLI finds its work dir by walking up from the current directory
    # to the first xeto.props, fan.props, or .git, then loads source libs from
    # src/xeto/ under it. See "Env Path" in the Xeto tools Setup docs.
    # The xeto.props here makes this folder the work dir, so the webinar lib
    # from the phable.dev Xeto intro is found instead of the repo-root .git.
    monkeypatch.chdir(Path(__file__).parent)


SITE = {"id": Ref("site"), "site": Marker(), "spec": Ref("ph::Site")}
SITEMETER = {
    "id": Ref("site-meter"),
    "elec": Marker(),
    "meter": Marker(),
    "siteMeter": Marker(),
    "equip": Marker(),
    "spec": Ref("webinar::ElecSiteMeter"),
    "siteRef": Ref("site"),
}

SITEMETER_PT = {
    "id": Ref("site-meter-point"),
    "point": Marker(),
    "spec": Ref("ph.elec.x::ElecAcTotalImportActiveDemandSensor"),
    "kind": "Number",
    "unit": "kW",
    "elec": Marker(),
    "ac": Marker(),
    "total": Marker(),
    "import": Marker(),
    "active": Marker(),
    "power": Marker(),
    "demand": Marker(),
    "sensor": Marker(),
    "equipRef": Ref("site-meter"),
    "siteRef": Ref("site"),
    "tz": "New_York",
}

SUBMETER1 = {
    "id": Ref("submeter1"),
    "elec": Marker(),
    "meter": Marker(),
    "submeter": Marker(),
    "submeterOf": Ref("site-meter"),
    "equip": Marker(),
    "spec": Ref("webinar::ElecSubmeter"),
    "siteRef": Ref("site"),
}
SUBMETER1_PT = {
    "id": Ref("submeter1-point"),
    "point": Marker(),
    "spec": Ref("ph.elec.x::ElecAcTotalImportActiveDemandSensor"),
    "kind": "Number",
    "unit": "kW",
    "elec": Marker(),
    "ac": Marker(),
    "total": Marker(),
    "import": Marker(),
    "active": Marker(),
    "power": Marker(),
    "demand": Marker(),
    "sensor": Marker(),
    "equipRef": Ref("submeter1"),
    "siteRef": Ref("site"),
    "tz": "New_York",
}

SUBMETER2 = {
    "id": Ref("submeter2"),
    "elec": Marker(),
    "meter": Marker(),
    "submeter": Marker(),
    "submeterOf": Ref("site-meter"),
    "equip": Marker(),
    "spec": Ref("webinar::ElecSubmeter"),
    "siteRef": Ref("site"),
}

SUBMETER2_PT = {
    "id": Ref("submeter2-point"),
    "point": Marker(),
    "spec": Ref("ph.elec.x::ElecAcTotalImportActiveDemandSensor"),
    "kind": "Number",
    "unit": "kW",
    "elec": Marker(),
    "ac": Marker(),
    "total": Marker(),
    "import": Marker(),
    "active": Marker(),
    "power": Marker(),
    "demand": Marker(),
    "sensor": Marker(),
    "equipRef": Ref("submeter2"),
    "siteRef": Ref("site"),
    "tz": "New_York",
}


COLS = [GridCol("id"), GridCol("level"), GridCol("slot"), GridCol("msg")]


@pytest.mark.parametrize(
    "recs,expected",
    [
        (
            [
                SITE,
                SITEMETER,
                SITEMETER_PT,
                SUBMETER1,
                SUBMETER1_PT,
                SUBMETER2,
                SUBMETER2_PT,
            ],
            Grid({"ver": "3.0"}, COLS, []),
        ),
        (
            [
                SITE,
                SITEMETER,
                # SITEMETER_PT,
                SUBMETER1,
                SUBMETER1_PT,
                SUBMETER2,
                SUBMETER2_PT,
            ],
            Grid(
                {"ver": "3.0"},
                COLS,
                [
                    {
                        "id": Ref("site-meter"),
                        "level": "err",
                        "slot": "points._0",
                        "msg": "Missing required Point: ph.elec.x::ElecAcTotalImportActiveDemandSensor",
                    }
                ],
            ),
        ),
        (
            [
                SITE,
                SITEMETER,
                {k: v for k, v in SITEMETER_PT.items() if k != "demand"},
                SUBMETER1,
                SUBMETER1_PT,
                SUBMETER2,
                SUBMETER2_PT,
            ],
            Grid(
                {"ver": "3.0"},
                COLS,
                [
                    {
                        "id": Ref("site-meter-point"),
                        "level": "err",
                        "slot": "demand",
                        "msg": "Missing required slot 'demand'",
                    },
                ],
            ),
        ),
        (
            # required points are matched by the point's spec ref, so a point with
            # all the right tags but a different spec does not satisfy the meter
            [
                SITE,
                SITEMETER,
                {**SITEMETER_PT, "spec": Ref("ph::Point")},
                SUBMETER1,
                SUBMETER1_PT,
                SUBMETER2,
                SUBMETER2_PT,
            ],
            Grid(
                {"ver": "3.0"},
                COLS,
                [
                    {
                        "id": Ref("site-meter"),
                        "level": "err",
                        "slot": "points._0",
                        "msg": "Missing required Point: ph.elec.x::ElecAcTotalImportActiveDemandSensor",
                    },
                ],
            ),
        ),
        (
            # a record-level error has no slot, so its row has no "slot" key
            [
                SITE,
                SITEMETER,
                {k: v for k, v in SITEMETER_PT.items() if k != "spec"},
                SUBMETER1,
                SUBMETER1_PT,
                SUBMETER2,
                SUBMETER2_PT,
            ],
            Grid(
                {"ver": "3.0"},
                COLS,
                [
                    {
                        "id": Ref("site-meter"),
                        "level": "err",
                        "slot": "points._0",
                        "msg": "Missing required Point: ph.elec.x::ElecAcTotalImportActiveDemandSensor",
                    },
                    {
                        "id": Ref("site-meter-point"),
                        "level": "err",
                        "msg": "Missing 'spec' ref tag",
                    },
                ],
            ),
        ),
    ],
)
def test_validate(
    recs: list[dict[str, Any]], expected: Grid, xeto_cli: XetoCLI
) -> None:
    assert xeto_cli.validate(recs) == expected


def _elec_demand_point(quantity: str, unit: str) -> dict[str, Any]:
    return {
        "id": Ref(f"{quantity}-demand-point"),
        "point": Marker(),
        "spec": Ref(
            f"ph.elec.x::ElecAcTotalImport{quantity.capitalize()}DemandSensor"
        ),
        "kind": "Number",
        "unit": unit,
        "elec": Marker(),
        "ac": Marker(),
        "total": Marker(),
        "import": Marker(),
        quantity: Marker(),
        "power": Marker(),
        "demand": Marker(),
        "sensor": Marker(),
        "siteRef": Ref("site"),
        "tz": "New_York",
    }


# ph.elec 5.0.0 bug: apparent and reactive sensors carry {elec, power, <quantity>},
# which matches both ElecPower and ApparentPower/ReactivePower. These are siblings
# under the single-select ph::Quantity choice, so validation reports a conflict.
# Active power is clean because ActivePower is a subtype of ElecPower.
# Remove the xfail markers once a fixed ph.elec ships.
QUANTITY_CONFLICT_BUG = (
    "ph.elec 5.0.0: Conflicting choice 'ph::Quantity' for apparent/reactive sensors"
)


@pytest.mark.parametrize(
    "quantity,unit",
    [
        ("active", "kW"),
        pytest.param(
            "apparent",
            "kVA",
            marks=pytest.mark.xfail(
                strict=True, raises=AssertionError, reason=QUANTITY_CONFLICT_BUG
            ),
        ),
        pytest.param(
            "reactive",
            "kVAR",
            marks=pytest.mark.xfail(
                strict=True, raises=AssertionError, reason=QUANTITY_CONFLICT_BUG
            ),
        ),
    ],
)
def test_validate_elec_demand_point_quantity(
    quantity: str, unit: str, xeto_cli: XetoCLI
) -> None:
    recs = [SITE, _elec_demand_point(quantity, unit)]
    assert xeto_cli.validate(recs, graph=False) == Grid({"ver": "3.0"}, COLS, [])
